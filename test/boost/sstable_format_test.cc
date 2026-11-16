/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// Format-agnostic sstable validation test.
//
// Every case writes mutations straight into the sstable writer of the format
// under test and reads them back through the sstable readers, comparing against
// an in-memory reader over the same mutations. Nothing in the test body names
// an sstable version or a file component: all of that lives in the
// format_descriptor, so that a new format is covered by adding a descriptor.

#include <filesystem>
#include <fstream>
#include <map>
#include <set>

#include <boost/test/unit_test.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <seastar/core/thread.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/defer.hh>

#include "test/lib/scylla_test_case.hh"
#include "test/lib/sstable_test_env.hh"
#include "test/lib/sstable_utils.hh"
#include "test/lib/mutation_assertions.hh"
#include "test/lib/log.hh"

#include "sstables/sstables.hh"
#include "sstables/sstable_writer.hh"
#include "sstables/abstract_index_reader.hh"
#include "sstables/compressor.hh"
#include "sstables/version.hh"
#include "readers/from_mutations.hh"
#include "readers/mutation_reader.hh"
#include "mutation/mutation_rebuilder.hh"
#include "mutation/mutation_fragment_stream_validator.hh"
#include "partition_slice_builder.hh"
#include "schema/schema_builder.hh"
#include "dht/i_partitioner.hh"
#include "db/config.hh"
#include "db/extensions.hh"
#include "init.hh"
#include "test/lib/tmpdir.hh"
#include "test/lib/random_schema.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/mutation_source_test.hh"
#include "query/query-request.hh"
#include "mutation/counters.hh"
#include "mutation/collection_mutation.hh"
#include "types/list.hh"
#include "types/map.hh"
#include "types/set.hh"
#include "types/tuple.hh"
#include "types/user.hh"
#include "types/vector.hh"

using namespace sstables;

namespace {

//
// Fixed points in time. Nothing in the test depends on the clock.
//

const api::timestamp_type base_timestamp = 1'700'000'000'000'000;
const gc_clock::time_point base_gc_time = gc_clock::time_point(gc_clock::duration(1'700'000'000));
const db_clock::time_point base_db_time = db_clock::time_point(std::chrono::duration_cast<db_clock::duration>(std::chrono::seconds(1'700'000'000)));

//
// Format descriptor
//

enum class compression_kind { none, lz4, zstd };

const compression_kind all_compression_kinds[] = {compression_kind::none, compression_kind::lz4, compression_kind::zstd};

std::string_view to_string(compression_kind c) {
    switch (c) {
    case compression_kind::none: return "none";
    case compression_kind::lz4: return "lz4";
    case compression_kind::zstd: return "zstd";
    }
    abort();
}

// One element of the partition stream, as it went into the writer.
struct stream_element {
    enum class kind { clustering_row, range_tombstone_change, partition_end };
    kind k;
    size_t partition;                   // index of the partition, in write (ring) order
    std::optional<clustering_key> ck;   // engaged for clustering rows
    uint64_t end_offset;                // position in the uncompressed data stream after the element
};

struct written_sstable {
    shared_sstable sst;
    schema_ptr schema;
    std::vector<dht::decorated_key> keys;       // in write order
    std::vector<stream_element> elements;       // in write order
};

struct format_capabilities {
    bool counters = true;
    bool encryption = true;
};

// One place where the format cuts the data: an index block, a compression chunk,
// later a Parquet page or row group.
struct boundary_knob {
    sstring name;
    // The setting the structural cases use. Small, so that tiny data crosses many cuts.
    size_t test_value;
    // The smallest legal setting: as many cuts as the format can make.
    size_t min_value;
    // True if cuts are positions in the whole data stream (they can fall on a partition
    // boundary), false if the cuts restart with each partition.
    bool spans_partitions;
    // True if the positions of the cuts are stream_element::end_offset multiples of test_value.
    bool cuts_are_stream_offsets;
    std::function<bool(compression_kind)> applicable;
    // Applies the setting. Takes both the schema and the writer config, because some
    // knobs live in one and some in the other.
    std::function<void(size_t value, compression_kind, schema_builder&, sstable_writer_config&)> apply;
    // Reports which stream elements begin a new unit, as indexes into written_sstable::elements.
    std::function<std::vector<size_t>(test_env&, const written_sstable&)> observe_cuts;
};

struct format_descriptor {
    sstring name;
    std::function<shared_sstable(test_env&, schema_ptr, db_clock::time_point now)> make_sstable;
    std::function<sstable_writer_config(test_env&)> writer_config;
    // Opens the files of an sstable again, with another schema: what a table does with
    // its sstables after its schema was altered.
    std::function<shared_sstable(test_env&, const shared_sstable&, schema_ptr)> reopen;
    // Fails unless the files on disk really are this format.
    std::function<void(test_env&, const shared_sstable&)> assert_format;
    format_capabilities caps;
    std::vector<boundary_knob> knobs;
};

// Which of the given components of an sstable exist on disk, under the file names an
// sstable with `expected_prefix` has. The names are built here, not taken from the sstable object.
std::set<std::string> components_on_disk(test_env& env, const shared_sstable& sst, std::string_view expected_prefix,
        std::initializer_list<std::string_view> candidates) {
    std::set<std::string> ret;
    for (const auto component : candidates) {
        const auto name = fmt::format("{}{}-big-{}", expected_prefix, sst->generation(), component);
        if (std::filesystem::exists(env.tempdir().path() / name)) {
            ret.emplace(component);
        }
    }
    return ret;
}

std::vector<size_t> observe_index_block_cuts(test_env& env, const written_sstable& w) {
    std::vector<size_t> cuts;
    std::optional<size_t> current_partition;
    std::unique_ptr<abstract_index_reader> ir;
    auto close_ir = defer([&ir] () noexcept {
        if (ir) {
            ir->close().get();
        }
    });
    uint64_t prev_pos = 0;
    for (size_t i = 0; i < w.elements.size(); ++i) {
        const auto& e = w.elements[i];
        if (e.k != stream_element::kind::clustering_row) {
            continue;
        }
        const bool new_partition = current_partition != e.partition;
        if (new_partition) {
            if (ir) {
                ir->close().get();
            }
            ir = w.sst->make_index_reader(env.make_reader_permit());
            ir->advance_to_definitely_present_partition(w.keys[e.partition]).get();
            current_partition = e.partition;
        }
        ir->advance_to(position_in_partition_view::for_key(*e.ck)).get();
        const auto pos = ir->data_file_positions().start;
        if (!new_partition && pos != prev_pos) {
            cuts.push_back(i);
        }
        prev_pos = pos;
    }
    return cuts;
}

std::vector<size_t> observe_stream_offset_cuts(const written_sstable& w, size_t unit) {
    std::vector<size_t> cuts;
    uint64_t prev_end = 0;
    for (size_t i = 0; i < w.elements.size(); ++i) {
        const auto end = w.elements[i].end_offset;
        if (i > 0 && end / unit > prev_end / unit) {
            cuts.push_back(i);
        }
        prev_end = end;
    }
    return cuts;
}

std::string_view compressor_name(compression_kind c) {
    switch (c) {
    case compression_kind::none: return "";
    case compression_kind::lz4: return "LZ4Compressor";
    case compression_kind::zstd: return "ZstdCompressor";
    }
    abort();
}

boundary_knob make_row_index_block_knob() {
    return boundary_knob{
        .name = "row_index_block",
        .test_value = 512,
        .min_value = 1,
        .spans_partitions = false,
        .cuts_are_stream_offsets = false,
        .applicable = [] (compression_kind) { return true; },
        .apply = [] (size_t value, compression_kind, schema_builder&, sstable_writer_config& cfg) {
            cfg.promoted_index_block_size = value;
            // Auto-scaling doubles the block size in large partitions, keep the cuts where the case puts them.
            cfg.promoted_index_auto_scale_threshold = std::numeric_limits<size_t>::max();
        },
        .observe_cuts = observe_index_block_cuts,
    };
}

boundary_knob make_compression_chunk_knob() {
    const size_t chunk_size = 1024;
    return boundary_knob{
        .name = "compression_chunk",
        .test_value = chunk_size,
        .min_value = chunk_size,
        .spans_partitions = true,
        .cuts_are_stream_offsets = true,
        .applicable = [] (compression_kind c) { return c != compression_kind::none; },
        .apply = [] (size_t value, compression_kind c, schema_builder& sb, sstable_writer_config&) {
            sb.set_compressor_params(compression_parameters(std::map<sstring, sstring>{
                {compression_parameters::SSTABLE_COMPRESSION, sstring(compressor_name(c))},
                {compression_parameters::CHUNK_LENGTH_KB, fmt::to_string(value / 1024)},
            }));
        },
        .observe_cuts = [chunk_size] (test_env&, const written_sstable& w) {
            BOOST_REQUIRE_EQUAL(w.sst->get_compression().uncompressed_chunk_length(), chunk_size);
            // The recorded offsets have to be offsets in the uncompressed stream for the cuts to be meaningful.
            BOOST_REQUIRE_EQUAL(w.sst->get_compression().uncompressed_file_length(), w.elements.back().end_offset);
            return observe_stream_offset_cuts(w, chunk_size);
        },
    };
}

format_descriptor make_m_format_descriptor(sstable_version_types version) {
    const bool bti_index = version >= sstable_version_types::ms;
    return format_descriptor{
        .name = fmt::to_string(version),
        .make_sstable = [version] (test_env& env, schema_ptr s, db_clock::time_point now) {
            return env.make_sstable(std::move(s), env.new_generation(), version, sstable_format_types::big, default_sstable_buffer_size, now);
        },
        .writer_config = [] (test_env& env) {
            return env.manager().configure_writer();
        },
        .reopen = [version] (test_env& env, const shared_sstable& sst, schema_ptr s) {
            return env.reusable_sst(std::move(s), sst->generation(), version).get();
        },
        .assert_format = [version, bti_index] (test_env& env, const shared_sstable& sst) {
            const auto components = components_on_disk(env, sst, fmt::format("{}-", version),
                    {"Data.db", "TOC.txt", "Index.db", "Summary.db", "Partitions.db", "Rows.db"});
            BOOST_REQUIRE_MESSAGE(components.contains("Data.db") && components.contains("TOC.txt"),
                    fmt::format("format {}: unexpected component set {}", version, components));
            const bool has_bti = components.contains("Partitions.db") && components.contains("Rows.db");
            const bool has_classic = components.contains("Index.db") && components.contains("Summary.db");
            BOOST_REQUIRE_MESSAGE(has_bti == bti_index && has_classic == !bti_index,
                    fmt::format("format {}: unexpected index components in {}", version, components));
        },
        .caps = {},
        .knobs = {make_row_index_block_knob(), make_compression_chunk_knob()},
    };
}

std::vector<format_descriptor> all_formats() {
    std::vector<format_descriptor> ret;
    for (const auto version : writable_sstable_versions) {
        ret.push_back(make_m_format_descriptor(version));
    }
    return ret;
}

//
// Shared core: write, read, compare
//

// Encryption is a schema extension plus an extension on the files of the sstable.
struct encryption_options {
    const db::extensions& extensions;
    sstring key_file;
};

const sstring encryption_extension_name = "scylla_encryption_options";

struct write_options {
    compression_kind compression = compression_kind::none;
    const encryption_options* encryption = nullptr;
    const boundary_knob* knob = nullptr;    // set to its test_value, if engaged
    bool knob_at_min = false;               // set the knob to its min_value instead
    // Any number of knobs, each with the value to set it to.
    std::vector<std::pair<const boundary_knob*, size_t>> knob_settings;
};

struct write_context {
    schema_ptr schema;
    sstable_writer_config cfg;
};

// Applies the write options to the schema and the writer config. The schema returned
// is the one the mutations of the case have to be built with.
write_context prepare_write(test_env& env, const format_descriptor& fmt, schema_builder sb, const write_options& opts) {
    auto cfg = fmt.writer_config(env);
    // An sstable can only be sealed by a shard which owns some of its data. The test writes
    // everything on one shard, so every key has to belong to it, however many shards there are.
    sb.with_sharder(1, 0);
    if (opts.compression == compression_kind::none) {
        sb.set_compressor_params(compression_parameters::no_compression());
    } else {
        sb.set_compressor_params(compression_parameters(std::map<sstring, sstring>{
            {compression_parameters::SSTABLE_COMPRESSION, sstring(compressor_name(opts.compression))},
        }));
    }
    if (opts.encryption) {
        const auto make_extension = opts.encryption->extensions.schema_extensions().at(encryption_extension_name);
        sb.add_extension(encryption_extension_name, make_extension(db::extensions::map_type{
            {"key_provider", "LocalFileSystemKeyProviderFactory"},
            {"secret_key_file", opts.encryption->key_file},
            {"cipher_algorithm", "AES/CBC/PKCS5Padding"},
            {"secret_key_strength", "128"},
        }));
    }
    if (opts.knob) {
        BOOST_REQUIRE(opts.knob->applicable(opts.compression));
        opts.knob->apply(opts.knob_at_min ? opts.knob->min_value : opts.knob->test_value, opts.compression, sb, cfg);
    }
    for (const auto& [knob, value] : opts.knob_settings) {
        BOOST_REQUIRE(knob->applicable(opts.compression));
        knob->apply(value, opts.compression, sb, cfg);
    }
    return write_context{sb.build(), std::move(cfg)};
}

// Forwards the stream to the sstable writer, recording where each element ended up.
class recording_consumer {
    sstable_writer _writer;
    written_sstable& _out;
private:
    void record(stream_element::kind k, std::optional<clustering_key> ck) {
        _out.elements.push_back(stream_element{k, _out.keys.size() - 1, std::move(ck), _writer.data_file_position_for_tests()});
    }
public:
    recording_consumer(sstable_writer writer, written_sstable& out) : _writer(std::move(writer)), _out(out) { }
    void consume_new_partition(const dht::decorated_key& dk) {
        _out.keys.push_back(dk);
        _writer.consume_new_partition(dk);
    }
    void consume(tombstone t) {
        _writer.consume(t);
    }
    stop_iteration consume(static_row&& sr) {
        return _writer.consume(std::move(sr));
    }
    stop_iteration consume(clustering_row&& cr) {
        auto ck = cr.key();
        const auto ret = _writer.consume(std::move(cr));
        record(stream_element::kind::clustering_row, std::move(ck));
        return ret;
    }
    stop_iteration consume(range_tombstone_change&& rtc) {
        const auto ret = _writer.consume(std::move(rtc));
        record(stream_element::kind::range_tombstone_change, std::nullopt);
        return ret;
    }
    stop_iteration consume_end_of_partition() {
        const auto ret = _writer.consume_end_of_partition();
        record(stream_element::kind::partition_end, std::nullopt);
        return ret;
    }
    void consume_end_of_stream() {
        _writer.consume_end_of_stream();
    }
};

// Mutations have to be in ring order and unique, like any partition stream.
void sort_mutations(utils::chunked_vector<mutation>& muts) {
    std::sort(muts.begin(), muts.end(), mutation_decorated_key_less_comparator());
    for (size_t i = 1; i < muts.size(); ++i) {
        BOOST_REQUIRE(!muts[i - 1].decorated_key().equal(*muts[i].schema(), muts[i].decorated_key()));
    }
}

written_sstable write_sstable(test_env& env, const format_descriptor& fmt, const write_context& ctx, const utils::chunked_vector<mutation>& muts,
        db_clock::time_point now = base_db_time) {
    written_sstable ret;
    ret.schema = ctx.schema;
    ret.sst = fmt.make_sstable(env, ctx.schema, now);
    {
        auto rd = make_mutation_reader_from_mutations(ctx.schema, env.make_reader_permit(), muts);
        auto close_rd = deferred_close(rd);
        rd.consume_in_thread(recording_consumer(ret.sst->get_writer(*ctx.schema, muts.size(), ctx.cfg, encoding_stats{}), ret));
    }
    ret.sst->load(ctx.schema->get_sharder()).get();
    BOOST_REQUIRE_EQUAL(ret.keys.size(), muts.size());
    fmt.assert_format(env, ret.sst);
    return ret;
}

// Reads everything the reader has, passing the fragment stream through the validator
// before rebuilding it into mutations.
utils::chunked_vector<mutation> read_validated(mutation_reader rd) {
    auto close_rd = deferred_close(rd);
    const auto s = rd.schema();
    mutation_fragment_stream_validating_filter validator("sstable_format_test", *s, mutation_fragment_stream_validation_level::clustering_key);
    utils::chunked_vector<mutation> ret;
    std::optional<mutation_rebuilder_v2> rebuilder;
    while (auto mfo = rd().get()) {
        if (mfo->is_partition_start()) {
            validator(mfo->as_partition_start().key());
            rebuilder.emplace(s);
        }
        validator(*mfo);
        const bool is_end = mfo->is_end_of_partition();
        BOOST_REQUIRE(rebuilder);
        rebuilder->consume(std::move(*mfo));
        if (is_end) {
            ret.push_back(std::move(*rebuilder->consume_end_of_stream()));
            rebuilder.reset();
        }
    }
    BOOST_REQUIRE(!rebuilder);
    validator.on_end_of_stream();
    return ret;
}

size_t count_rows(const utils::chunked_vector<mutation>& muts) {
    size_t ret = 0;
    for (const auto& m : muts) {
        ret += m.partition().clustered_rows().calculate_size();
    }
    return ret;
}

enum class expect { partitions, rows };

struct read_counters {
    uint64_t sstables = 0;
    uint64_t reads = 0;
};

void compare(std::string_view what, const utils::chunked_vector<mutation>& got, const utils::chunked_vector<mutation>& expected, expect e) {
    BOOST_TEST_CONTEXT(what) {
        // A read which is expected to return nothing would pass against a reader which returns nothing.
        BOOST_REQUIRE(!expected.empty());
        if (e == expect::rows) {
            BOOST_REQUIRE_GT(count_rows(expected), 0);
        }
        BOOST_REQUIRE_EQUAL(got.size(), expected.size());
        for (size_t i = 0; i < got.size(); ++i) {
            assert_that(got[i]).is_equal_to(expected[i]);
        }
    }
}

// Reads the sstable in all read modes and compares each against the oracle:
// an in-memory reader over the mutations, given the same schema, range and slice.
// `probes` are elements of the stream which get a single-row read each.
void verify(test_env& env, const written_sstable& w, const utils::chunked_vector<mutation>& muts, read_counters& counters,
        const std::vector<size_t>& probes = {}) {
    const auto& s = w.schema;
    const auto rev_s = s->make_reversed();
    auto permit = env.make_reader_permit();
    ++counters.sstables;

    auto check = [&] (std::string_view what, schema_ptr query_schema, const dht::partition_range& pr, const query::partition_slice& slice, expect e) {
        ++counters.reads;
        compare(what,
                read_validated(w.sst->make_reader(query_schema, permit, pr, slice)),
                read_validated(make_mutation_reader_from_mutations(query_schema, permit, muts, pr, slice)),
                e);
    };

    const auto full_slice = s->full_slice();
    const auto rev_full_slice = partition_slice_builder(*rev_s).with_option<query::partition_slice::option::reversed>().build();

    ++counters.reads;
    compare("full scan", read_validated(w.sst->make_full_scan_reader(s, permit)), muts, expect::partitions);
    check("full range", s, query::full_partition_range, full_slice, expect::partitions);
    check("reverse, full range", rev_s, query::full_partition_range, rev_full_slice, expect::partitions);

    if (muts.size() >= 3) {
        const auto inner = dht::partition_range::make(
                {dht::ring_position(muts.front().decorated_key()), false},
                {dht::ring_position(muts.back().decorated_key()), false});
        check("inner partition range", s, inner, full_slice, expect::partitions);
        const auto tail = dht::partition_range::make_starting_with({dht::ring_position(muts[1].decorated_key()), true});
        check("partition range to the end", s, tail, full_slice, expect::partitions);
    }

    for (const auto& m : muts) {
        const auto pr = dht::partition_range::make_singular(m.decorated_key());
        check("point read", s, pr, full_slice, expect::partitions);

        std::vector<clustering_key> keys;
        for (const auto& re : m.partition().clustered_rows()) {
            keys.push_back(re.key());
        }
        if (keys.size() < 3) {
            continue;
        }
        const auto& lo = keys[1];
        const auto& hi = keys[keys.size() - 2];
        const auto inclusive = partition_slice_builder(*s)
                .with_range(query::clustering_range::make({lo, true}, {hi, true}))
                .build();
        check("clustering slice, inclusive", s, pr, inclusive, expect::rows);
        const auto exclusive = partition_slice_builder(*s)
                .with_range(query::clustering_range::make({keys.front(), false}, {keys.back(), false}))
                .build();
        check("clustering slice, exclusive", s, pr, exclusive, expect::rows);
        const auto two_ranges = partition_slice_builder(*s)
                .with_range(query::clustering_range::make_singular(keys.front()))
                .with_range(query::clustering_range::make_singular(keys.back()))
                .build();
        check("clustering slice, two singular ranges", s, pr, two_ranges, expect::rows);
        // A native reversed slice has its ranges in the order of the reversed schema.
        const auto rev_slice = partition_slice_builder(*rev_s)
                .with_range(query::clustering_range::make({hi, true}, {lo, true}))
                .with_option<query::partition_slice::option::reversed>()
                .build();
        check("reverse clustering slice", rev_s, pr, rev_slice, expect::rows);
    }

    for (const auto idx : probes) {
        const auto& e = w.elements.at(idx);
        if (e.k != stream_element::kind::clustering_row) {
            continue;
        }
        const auto pr = dht::partition_range::make_singular(w.keys[e.partition]);
        const auto slice = partition_slice_builder(*s)
                .with_range(query::clustering_range::make_singular(*e.ck))
                .build();
        check("single row at a cut", s, pr, slice, expect::rows);
    }
}

//
// Case accounting. A case which silently does not run is a false green: every test
// asserts the number of sstables it verified per format.
//

class case_accounting {
    std::map<sstring, read_counters> _per_format;
public:
    read_counters& of(const format_descriptor& fmt) {
        return _per_format[fmt.name];
    }
    void check_and_report(std::string_view test_name, uint64_t expected_sstables_per_format) {
        const auto formats = all_formats();
        BOOST_REQUIRE_EQUAL(_per_format.size(), formats.size());
        for (const auto& [name, counters] : _per_format) {
            fmt::print("{}: format {}: {} sstables verified with {} reads\n", test_name, name, counters.sstables, counters.reads);
            BOOST_REQUIRE_EQUAL(counters.sstables, expected_sstables_per_format);
        }
    }
};

//
// Group D: structural edges
//

bytes make_blob(size_t size, uint8_t seed) {
    bytes ret(bytes::initialized_later(), size);
    for (size_t i = 0; i < size; ++i) {
        ret[i] = int8_t(seed + i * 31);
    }
    return ret;
}

schema_builder structural_schema_builder() {
    return schema_builder(this_smp_shard_count(), "ks", "structural")
            .with_column("pk", int32_type, column_kind::partition_key)
            .with_column("ck", int32_type, column_kind::clustering_key)
            .with_column("s", bytes_type, column_kind::static_column)
            .with_column("v", bytes_type);
}

mutation make_structural_partition(schema_ptr s, int pk, int rows, size_t payload) {
    mutation m(s, dht::decorate_key(*s, partition_key::from_single_value(*s, int32_type->decompose(pk))));
    for (int r = 0; r < rows; ++r) {
        const auto ck = clustering_key::from_single_value(*s, int32_type->decompose(r));
        m.set_clustered_cell(ck, "v", data_value(make_blob(payload, pk * 16 + r)), base_timestamp);
    }
    return m;
}

void set_row_blob(mutation& m, int row, size_t size) {
    const auto& s = *m.schema();
    const auto ck = clustering_key::from_single_value(s, int32_type->decompose(row));
    m.set_clustered_cell(ck, "v", data_value(make_blob(size, row)), base_timestamp + 1);
}

struct structural_shape {
    sstring name;
    // True if the shape only makes sense for knobs whose cuts are positions in the whole data
    // stream. Cuts which restart with each partition cannot fall on a partition boundary, and
    // (in the m formats) are not moved by what precedes the first clustering row.
    bool needs_spanning_knob;
    // If engaged, the case puts a cut exactly at the end of an element of this kind,
    // instead of searching for the point where a cut moves between elements.
    std::optional<stream_element::kind> exact_cut_kind;
    // Builds the mutations (in ring order). Growing `pad` by one grows the stream by one byte
    // somewhere before the cuts the shape is interested in.
    std::function<utils::chunked_vector<mutation>(schema_ptr, size_t unit, size_t pad)> make;
};

std::vector<structural_shape> structural_shapes() {
    // Three partitions, so that partition range reads have an inner range. The payloads stay
    // within [128, 16383] bytes, where the length prefix is two bytes wide and one more byte of
    // payload is exactly one more byte of stream.
    auto base = [] (schema_ptr s, size_t unit) {
        utils::chunked_vector<mutation> muts;
        for (int pk = 0; pk < 3; ++pk) {
            muts.push_back(make_structural_partition(s, pk, 12, unit / 4));
        }
        sort_mutations(muts);
        return muts;
    };
    return {
        {"row boundary", false, std::nullopt, [base] (schema_ptr s, size_t unit, size_t pad) {
            auto muts = base(s, unit);
            set_row_blob(muts[1], 0, unit / 4 + pad);
            return muts;
        }},
        {"range tombstone over the cut", false, std::nullopt, [base] (schema_ptr s, size_t unit, size_t pad) {
            auto muts = base(s, unit);
            auto& m = muts[1];
            set_row_blob(m, 0, unit / 4 + pad);
            // Deletes rows 1..10 with a timestamp lower than their cells, so the rows stay
            // and the tombstone is open across every cut between them.
            m.partition().apply_row_tombstone(*s, range_tombstone(
                    clustering_key::from_single_value(*s, int32_type->decompose(1)), bound_kind::incl_start,
                    clustering_key::from_single_value(*s, int32_type->decompose(10)), bound_kind::incl_end,
                    tombstone(base_timestamp - 1, base_gc_time)));
            return muts;
        }},
        {"static row before the cut", true, std::nullopt, [base] (schema_ptr s, size_t unit, size_t pad) {
            auto muts = base(s, unit);
            muts[1].set_static_cell("s", data_value(make_blob(unit / 4 + pad, 7)), base_timestamp);
            return muts;
        }},
        // The end-of-partition marker is a single byte, so a cut which falls into it is a cut
        // exactly at the start of the next partition.
        {"partition boundary", true, stream_element::kind::partition_end, [] (schema_ptr s, size_t unit, size_t pad) {
            // Small partitions, so that cuts fall close to partition boundaries.
            utils::chunked_vector<mutation> muts;
            for (int pk = 0; pk < 6; ++pk) {
                muts.push_back(make_structural_partition(s, pk, 2, unit / 4));
            }
            sort_mutations(muts);
            set_row_blob(muts[0], 0, unit / 4 + pad);
            return muts;
        }},
    };
}

// Finds, by bisection over the padding, the point where a cut moves from one element to
// its neighbour, and verifies the sstables on both sides of it and exactly on it.
void run_structural_case(test_env& env, const format_descriptor& fmt, const boundary_knob& knob, compression_kind compression,
        const structural_shape& shape, read_counters& counters, const encryption_options* encryption = nullptr) {
    const write_options opts{.compression = compression, .encryption = encryption, .knob = &knob};
    const auto ctx = prepare_write(env, fmt, structural_schema_builder(), opts);
    const auto unit = knob.test_value;

    struct result {
        std::vector<size_t> cuts;
        bool cut_exactly_at_element_end = false;
        // End offsets of the elements of the kind the shape is interested in.
        std::vector<uint64_t> end_offsets;
    };
    // The sstables written while searching for the cut only get their cuts observed,
    // the ones around the cut are verified in full.
    auto run = [&] (size_t pad, bool full_verification) {
        const auto muts = shape.make(ctx.schema, unit, pad);
        const auto w = write_sstable(env, fmt, ctx, muts);
        result res;
        res.cuts = knob.observe_cuts(env, w);
        if (knob.cuts_are_stream_offsets) {
            for (const auto& e : w.elements) {
                if (!shape.exact_cut_kind || e.k == *shape.exact_cut_kind) {
                    res.cut_exactly_at_element_end |= e.end_offset % unit == 0;
                    res.end_offsets.push_back(e.end_offset);
                }
            }
        }
        if (!full_verification) {
            return res;
        }
        // Read the rows on both sides of every cut on their own.
        std::vector<size_t> probes;
        for (const auto cut : res.cuts) {
            for (const auto idx : {cut - 1, cut, cut + 1}) {
                if (idx < w.elements.size()) {
                    probes.push_back(idx);
                }
            }
        }
        verify(env, w, muts, counters, probes);
        return res;
    };

    const auto at_zero = run(0, true);

    if (shape.exact_cut_kind) {
        // The offsets are known, so the padding which puts the end of an element exactly on
        // a cut can be computed: N-1, N and N+1 bytes again.
        BOOST_REQUIRE(knob.cuts_are_stream_offsets);
        BOOST_REQUIRE_GE(at_zero.end_offsets.size(), 2);
        const size_t pad = unit - at_zero.end_offsets.front() % unit;
        const auto before = run(pad - 1, true);
        const auto at = run(pad, true);
        run(pad + 1, true);
        BOOST_REQUIRE_MESSAGE(at.end_offsets.front() % unit == 0 && before.end_offsets.front() % unit == unit - 1,
                "no element ends exactly on the cut");
        return;
    }

    // Growing the stream by more than a whole row moves every cut after it by at least one element.
    const size_t max_pad = unit / 4 + 64;
    const auto at_max = run(max_pad, false);
    BOOST_REQUIRE_MESSAGE(!at_zero.cuts.empty(), "the case has no cuts at all");
    BOOST_REQUIRE_MESSAGE(at_zero.cuts != at_max.cuts, "the padding did not move any cut");

    size_t lo = 0;
    size_t hi = max_pad;
    while (hi - lo > 1) {
        const auto mid = lo + (hi - lo) / 2;
        if (run(mid, false).cuts == at_zero.cuts) {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    // `hi` is the first padding with the cut on the other side: N-1, N and N+1 bytes.
    const auto before = run(hi - 1, true);
    const auto at = run(hi, true);
    const auto after = run(hi + 1, true);
    BOOST_REQUIRE_MESSAGE(before.cuts == at_zero.cuts && at.cuts != at_zero.cuts && after.cuts != at_zero.cuts,
            "the cut was not straddled");
    if (knob.cuts_are_stream_offsets) {
        BOOST_REQUIRE_MESSAGE(at.cut_exactly_at_element_end && !before.cut_exactly_at_element_end,
                "no element ends exactly on the cut");
    }
}

// A single cell much larger than the unit, so that several cuts fall inside one element.
void run_big_cell_case(test_env& env, const format_descriptor& fmt, const boundary_knob& knob, compression_kind compression,
        read_counters& counters) {
    const write_options opts{.compression = compression, .knob = &knob};
    const auto ctx = prepare_write(env, fmt, structural_schema_builder(), opts);
    const auto unit = knob.test_value;

    utils::chunked_vector<mutation> muts;
    for (int pk = 0; pk < 3; ++pk) {
        muts.push_back(make_structural_partition(ctx.schema, pk, 4, 16));
    }
    sort_mutations(muts);
    set_row_blob(muts[1], 1, unit * 3 + 17);
    set_row_blob(muts[1], 2, unit * 3 + 17);

    const auto w = write_sstable(env, fmt, ctx, muts);
    const auto cuts = knob.observe_cuts(env, w);
    BOOST_REQUIRE_MESSAGE(!cuts.empty(), "the big cells did not cross any cut");
    verify(env, w, muts, counters, cuts);
}

//
// Groups A and B: types in every position, with edge values
//

bytes from_literal(const data_type& type, std::string_view literal) {
    return to_bytes(type->from_string(literal));
}

struct tested_type {
    sstring name;
    data_type type;
    // Serialized edge values. All valid for the type, all different as bytes.
    std::vector<bytes> values;
    // False for the types which cannot be part of a key or an element of a collection.
    bool key_legal = true;

    // The values which are distinct according to the comparator of the type, in type order.
    // Keys which compare equal are the same key, however different their bytes are.
    std::vector<bytes> key_values() const {
        auto ret = values;
        std::ranges::sort(ret, [this] (const bytes& a, const bytes& b) { return type->compare(a, b) < 0; });
        const auto dups = std::ranges::unique(ret, [this] (const bytes& a, const bytes& b) { return type->compare(a, b) == 0; });
        ret.erase(dups.begin(), dups.end());
        return ret;
    }
};

template <typename T>
std::vector<bytes> numeric_edges(const data_type& type) {
    std::vector<bytes> ret;
    for (const T v : {std::numeric_limits<T>::min(), T(-1), T(0), T(1), std::numeric_limits<T>::max()}) {
        ret.push_back(type->decompose(data_value(v)));
    }
    return ret;
}

template <typename T>
std::vector<bytes> floating_point_edges(const data_type& type) {
    std::vector<bytes> ret;
    using lim = std::numeric_limits<T>;
    for (const T v : {-lim::infinity(), lim::lowest(), T(-1.5), T(-0.0), T(0.0), lim::denorm_min(), T(1.5), lim::max(), lim::infinity(), lim::quiet_NaN()}) {
        ret.push_back(type->decompose(data_value(v)));
    }
    return ret;
}

std::vector<bytes> literals(const data_type& type, std::initializer_list<std::string_view> values) {
    std::vector<bytes> ret;
    for (const auto v : values) {
        ret.push_back(from_literal(type, v));
    }
    return ret;
}

// Values with the layout of a fixed-size integer, for the types which have no
// convenient literal for their extremes.
template <typename T>
std::vector<bytes> raw_integers(const data_type& integer_type, std::initializer_list<T> values) {
    std::vector<bytes> ret;
    for (const auto v : values) {
        ret.push_back(integer_type->decompose(data_value(v)));
    }
    return ret;
}

std::vector<tested_type> all_tested_types() {
    const auto int64_min = std::numeric_limits<int64_t>::min();
    const auto int64_max = std::numeric_limits<int64_t>::max();
    std::vector<tested_type> ret = {
        {"ascii", ascii_type, {to_bytes("a"), to_bytes("B"), to_bytes("~"), to_bytes(sstring(300, 'x'))}},
        {"text", utf8_type, {to_bytes("a"), to_bytes("\xc3\xbc\xe2\x82\xac\xf0\x9d\x84\x9e"), to_bytes(sstring(300, 'y'))}},
        {"blob", bytes_type, {bytes({0}), bytes({-1}), bytes({0, 0}), make_blob(300, 3)}},
        {"boolean", boolean_type, {boolean_type->decompose(data_value(false)), boolean_type->decompose(data_value(true))}},
        {"tinyint", byte_type, numeric_edges<int8_t>(byte_type)},
        {"smallint", short_type, numeric_edges<int16_t>(short_type)},
        {"int", int32_type, numeric_edges<int32_t>(int32_type)},
        {"bigint", long_type, numeric_edges<int64_t>(long_type)},
        {"float", float_type, floating_point_edges<float>(float_type)},
        {"double", double_type, floating_point_edges<double>(double_type)},
        {"decimal", decimal_type, literals(decimal_type, {"0", "1.0", "1.00", "-1E+30", "123456789012345678901234567890.123456789", "-0.000001"})},
        {"varint", varint_type, literals(varint_type, {"0", "-1", "1", "18446744073709551616", "-18446744073709551616",
                "100000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"})},
        {"duration", duration_type, literals(duration_type, {"1ns", "1mo2d3ns", "-1mo2d3ns", "1y2mo3w4d5h6m7s8ms9us10ns"}), false},
        {"inet", inet_addr_type, literals(inet_addr_type, {"0.0.0.0", "127.0.0.1", "255.255.255.255", "::1", "2001:db8:85a3::8a2e:370:7334"})},
        {"uuid", uuid_type, literals(uuid_type, {"00000000-0000-0000-0000-000000000000", "ffffffff-ffff-ffff-ffff-ffffffffffff", "6ba7b810-9dad-41d1-80b4-00c04fd430c8"})},
        {"timeuuid", timeuuid_type, literals(timeuuid_type, {"d2177dd0-eaa2-11de-a572-001b779c76e3", "1b671a64-40d5-11ee-be56-0242ac120002", "00000000-0000-1000-8080-808080808080"})},
        {"timestamp", timestamp_type, raw_integers<int64_t>(long_type, {int64_min, -1, 0, 1'700'000'000'000, int64_max})},
        {"date_legacy", date_type, raw_integers<int64_t>(long_type, {int64_min, -1, 0, 1'700'000'000'000, int64_max})},
        {"date", simple_date_type, raw_integers<int32_t>(int32_type, {0, 1, std::numeric_limits<int32_t>::min(), -1})},
        {"time", time_type, raw_integers<int64_t>(long_type, {0, 1, 86'399'999'999'999})},
    };
    for (const auto& t : ret) {
        std::set<bytes> distinct;
        for (const auto& v : t.values) {
            t.type->validate(bytes_view(v));
            BOOST_REQUIRE(distinct.insert(v).second);
        }
    }
    return ret;
}

const boundary_knob* per_partition_knob(const format_descriptor& fmt) {
    for (const auto& knob : fmt.knobs) {
        if (!knob.spans_partitions) {
            return &knob;
        }
    }
    return nullptr;
}

// One type as the partition key and as the clustering key, every value of the type
// as a partition and as a row. The per-partition index is at its smallest setting,
// so that the lookups by key go through the index.
void run_key_type_case(test_env& env, const format_descriptor& fmt, const tested_type& t, bool descending, compression_kind compression,
        read_counters& counters) {
    const auto keys = t.key_values();
    BOOST_REQUIRE_GE(keys.size(), 2);

    auto sb = schema_builder(this_smp_shard_count(), "ks", "keys")
            .with_column("pk", t.type, column_kind::partition_key)
            .with_column("ck", descending ? data_type(reversed_type_impl::get_instance(t.type)) : t.type, column_kind::clustering_key)
            .with_column("v", int32_type);
    const auto ctx = prepare_write(env, fmt, std::move(sb), {.compression = compression, .knob = per_partition_knob(fmt), .knob_at_min = true});
    const auto& s = ctx.schema;

    utils::chunked_vector<mutation> muts;
    for (const auto& pk : keys) {
        mutation m(s, dht::decorate_key(*s, partition_key::from_single_value(*s, pk)));
        int i = 0;
        for (const auto& ck : keys) {
            m.set_clustered_cell(clustering_key::from_single_value(*s, ck), "v", data_value(int32_t(i++)), base_timestamp);
        }
        // Keys which collapse into one row would leave the case testing less than it claims.
        BOOST_REQUIRE_EQUAL(m.partition().clustered_rows().calculate_size(), keys.size());
        muts.push_back(std::move(m));
    }
    sort_mutations(muts);
    BOOST_REQUIRE_EQUAL(muts.size(), keys.size());

    const auto w = write_sstable(env, fmt, ctx, muts);
    if (const auto* knob = per_partition_knob(fmt)) {
        // The lookups by clustering key only depend on the order of the type if there is an index to search.
        BOOST_REQUIRE_MESSAGE(!knob->observe_cuts(env, w).empty(), "the partitions have no index over their rows");
    }
    verify(env, w, muts, counters);
}

// Keys of the cells of a non-frozen list: time UUIDs in increasing order.
bytes list_cell_key(size_t i) {
    return from_literal(timeuuid_type, fmt::format("{:08x}-0000-1000-8080-808080808080", i + 1));
}

struct cells_schema {
    schema_builder builder;
    std::vector<tested_type> types;
    data_type frozen_udt;
    data_type multi_cell_udt;
    data_type tuple;
};

cells_schema make_cells_schema_builder() {
    auto types = all_tested_types();
    auto sb = schema_builder(this_smp_shard_count(), "ks", "cells")
            .with_column("pk", int32_type, column_kind::partition_key)
            .with_column("ck", int32_type, column_kind::clustering_key);
    std::vector<bytes> field_names;
    std::vector<data_type> field_types;
    for (const auto& t : types) {
        sb.with_column(to_bytes("s_" + t.name), t.type, column_kind::static_column);
        sb.with_column(to_bytes("r_" + t.name), t.type);
        field_names.push_back(to_bytes("f_" + t.name));
        field_types.push_back(t.type);
        if (!t.key_legal) {
            continue;
        }
        sb.with_column(to_bytes("fl_" + t.name), list_type_impl::get_instance(t.type, false));
        sb.with_column(to_bytes("fs_" + t.name), set_type_impl::get_instance(t.type, false));
        sb.with_column(to_bytes("fm_" + t.name), map_type_impl::get_instance(t.type, t.type, false));
        sb.with_column(to_bytes("l_" + t.name), list_type_impl::get_instance(t.type, true));
        sb.with_column(to_bytes("st_" + t.name), set_type_impl::get_instance(t.type, true));
        sb.with_column(to_bytes("m_" + t.name), map_type_impl::get_instance(t.type, t.type, true));
        sb.with_column(to_bytes("vec_" + t.name), vector_type_impl::get_instance(t.type, 3));
    }
    auto frozen_udt = user_type_impl::get_instance("ks", to_bytes("all_types"), field_names, field_types, false);
    auto multi_cell_udt = user_type_impl::get_instance("ks", to_bytes("all_types"), field_names, field_types, true);
    auto tuple = tuple_type_impl::get_instance(field_types);
    sb.with_column("fu", frozen_udt);
    sb.with_column("u", multi_cell_udt);
    sb.with_column("t", tuple);
    sb.with_column("s_m", map_type_impl::get_instance(int32_type, int32_type, true), column_kind::static_column);
    return cells_schema{std::move(sb), std::move(types), std::move(frozen_udt), std::move(multi_cell_udt), std::move(tuple)};
}

// Every type as a static and a regular column, as the element of frozen and non-frozen
// lists, sets and maps, of a vector, and as a field of a tuple and of frozen and
// non-frozen user types. Rows cycle through the edge values of every type.
utils::chunked_vector<mutation> make_cells_mutations(schema_ptr s, const cells_schema& cs) {
    size_t max_values = 0;
    for (const auto& t : cs.types) {
        max_values = std::max(max_values, t.values.size());
    }
    const auto col = [&s] (const sstring& name) -> const column_definition& {
        return *s->get_column_definition(to_bytes(name));
    };
    const auto live = [] (const data_type& type, bytes_view value) {
        return atomic_cell::make_live(*type, base_timestamp, value);
    };
    const auto live_member = [] (const data_type& type, bytes_view value) {
        return atomic_cell::make_live(*type, base_timestamp, value, atomic_cell::collection_member::yes);
    };

    utils::chunked_vector<mutation> muts;
    for (int pk = 0; pk < 3; ++pk) {
        mutation m(s, dht::decorate_key(*s, partition_key::from_single_value(*s, int32_type->decompose(pk))));
        for (const auto& t : cs.types) {
            m.set_static_cell(col("s_" + t.name), live(t.type, t.values[pk % t.values.size()]));
        }
        {
            collection_mutation_writer w({});
            for (int32_t k = 0; k < 3; ++k) {
                w.push_back(managed_bytes(int32_type->decompose(k)), live_member(int32_type, int32_type->decompose(k + pk)));
            }
            m.set_static_cell(col("s_m"), std::move(w).finish());
        }

        for (size_t r = 0; r < max_values; ++r) {
            const auto ck = clustering_key::from_single_value(*s, int32_type->decompose(int32_t(r)));
            std::vector<data_value> fields;
            collection_mutation_writer udt_writer({});
            for (size_t ti = 0; ti < cs.types.size(); ++ti) {
                const auto& t = cs.types[ti];
                const auto& value = t.values[r % t.values.size()];
                m.set_clustered_cell(ck, col("r_" + t.name), live(t.type, value));
                // Leave one field out in each row: a null field in the frozen types, a missing cell in the non-frozen one.
                if (ti % max_values == r) {
                    fields.push_back(data_value::make_null(t.type));
                } else {
                    fields.push_back(t.type->deserialize(bytes_view(value)));
                    udt_writer.push_back(managed_bytes(serialize_field_index(ti)), live_member(t.type, value));
                }
                if (!t.key_legal) {
                    continue;
                }

                const auto keys = t.key_values();
                // The frozen list and the vector take the values as they are, rotated.
                std::vector<data_value> rotated;
                for (size_t i = 0; i < t.values.size(); ++i) {
                    rotated.push_back(t.type->deserialize(bytes_view(t.values[(r + i) % t.values.size()])));
                }
                const auto frozen_list = list_type_impl::get_instance(t.type, false);
                m.set_clustered_cell(ck, col("fl_" + t.name), live(frozen_list, frozen_list->decompose(make_list_value(frozen_list, rotated))));
                const auto vector = vector_type_impl::get_instance(t.type, 3);
                m.set_clustered_cell(ck, col("vec_" + t.name), live(vector, vector->decompose(make_vector_value(vector,
                        {rotated[0], rotated[1 % rotated.size()], rotated[2 % rotated.size()]}))));

                // Sets and maps have their keys in type order. Each row leaves one key out.
                std::vector<data_value> set_elements;
                std::vector<std::pair<data_value, data_value>> map_elements;
                collection_mutation_writer list_writer({});
                collection_mutation_writer set_writer({});
                collection_mutation_writer map_writer({});
                for (size_t i = 0; i < keys.size(); ++i) {
                    list_writer.push_back(managed_bytes(list_cell_key(i)), live_member(t.type, keys[(r + i) % keys.size()]));
                    if (i == r % keys.size()) {
                        continue;
                    }
                    const auto& mapped = t.values[(r + i) % t.values.size()];
                    set_elements.push_back(t.type->deserialize(bytes_view(keys[i])));
                    map_elements.emplace_back(t.type->deserialize(bytes_view(keys[i])), t.type->deserialize(bytes_view(mapped)));
                    set_writer.push_back(managed_bytes(keys[i]), live_member(empty_type, bytes_view()));
                    map_writer.push_back(managed_bytes(keys[i]), live_member(t.type, mapped));
                }
                const auto frozen_set = set_type_impl::get_instance(t.type, false);
                m.set_clustered_cell(ck, col("fs_" + t.name), live(frozen_set, frozen_set->decompose(make_set_value(frozen_set, set_elements))));
                const auto frozen_map = map_type_impl::get_instance(t.type, t.type, false);
                m.set_clustered_cell(ck, col("fm_" + t.name), live(frozen_map, frozen_map->decompose(make_map_value(frozen_map, map_elements))));
                m.set_clustered_cell(ck, col("l_" + t.name), std::move(list_writer).finish());
                m.set_clustered_cell(ck, col("st_" + t.name), std::move(set_writer).finish());
                m.set_clustered_cell(ck, col("m_" + t.name), std::move(map_writer).finish());
            }
            m.set_clustered_cell(ck, col("fu"), live(cs.frozen_udt, cs.frozen_udt->decompose(make_user_value(cs.frozen_udt, fields))));
            m.set_clustered_cell(ck, col("t"), live(cs.tuple, cs.tuple->decompose(make_tuple_value(cs.tuple, fields))));
            m.set_clustered_cell(ck, col("u"), std::move(udt_writer).finish());
        }

        // A row with nothing but its marker: every column is null.
        m.partition().apply_insert(*s, clustering_key::from_single_value(*s, int32_type->decompose(int32_t(max_values))), base_timestamp);
        // A row with the empty value in every atomic column. Empty is not null.
        const auto empty_ck = clustering_key::from_single_value(*s, int32_type->decompose(int32_t(max_values + 1)));
        for (const auto& t : cs.types) {
            m.set_clustered_cell(empty_ck, col("r_" + t.name), live(t.type, bytes_view()));
        }
        BOOST_REQUIRE_EQUAL(m.partition().clustered_rows().calculate_size(), max_values + 2);
        muts.push_back(std::move(m));
    }
    sort_mutations(muts);
    return muts;
}

void run_cells_case(test_env& env, const format_descriptor& fmt, compression_kind compression, read_counters& counters,
        const encryption_options* encryption = nullptr) {
    auto cs = make_cells_schema_builder();
    const auto ctx = prepare_write(env, fmt, cs.builder,
            {.compression = compression, .encryption = encryption, .knob = per_partition_knob(fmt), .knob_at_min = true});
    const auto muts = make_cells_mutations(ctx.schema, cs);
    verify(env, write_sstable(env, fmt, ctx, muts), muts, counters);
}

void run_counters_case(test_env& env, const format_descriptor& fmt, compression_kind compression, read_counters& counters) {
    auto sb = schema_builder(this_smp_shard_count(), "ks", "counters")
            .with_column("pk", int32_type, column_kind::partition_key)
            .with_column("ck", int32_type, column_kind::clustering_key)
            .with_column("sc", counter_type, column_kind::static_column)
            .with_column("c", counter_type)
            .with_column("d", counter_type)
            .set_is_counter(true);
    const auto ctx = prepare_write(env, fmt, std::move(sb), {.compression = compression});
    const auto& s = ctx.schema;

    const counter_id ids[] = {
        counter_id(utils::UUID("00000000-0000-0000-0000-000000000001")),
        counter_id(utils::UUID("6ba7b810-9dad-41d1-80b4-00c04fd430c8")),
        counter_id(utils::UUID("ffffffff-ffff-ffff-ffff-ffffffffffff")),
    };
    const int64_t values[] = {std::numeric_limits<int64_t>::min(), -1, 0, 1, std::numeric_limits<int64_t>::max()};
    const auto make_counter = [&] (size_t shards, size_t first_value) {
        counter_cell_builder b;
        for (size_t i = 0; i < shards; ++i) {
            b.add_maybe_unsorted_shard(counter_shard(ids[i], values[(first_value + i) % std::size(values)], int64_t(i + 1)));
        }
        b.sort_and_remove_duplicates();
        return b.build(base_timestamp);
    };

    utils::chunked_vector<mutation> muts;
    for (int pk = 0; pk < 3; ++pk) {
        mutation m(s, dht::decorate_key(*s, partition_key::from_single_value(*s, int32_type->decompose(pk))));
        m.set_static_cell(*s->get_column_definition("sc"), make_counter(1 + pk, pk));
        for (int32_t r = 0; r < 5; ++r) {
            const auto ck = clustering_key::from_single_value(*s, int32_type->decompose(r));
            m.set_clustered_cell(ck, *s->get_column_definition("c"), make_counter(1 + r % 3, r));
            if (r % 2) {
                m.set_clustered_cell(ck, *s->get_column_definition("d"), atomic_cell::make_dead(base_timestamp, base_gc_time));
            }
        }
        muts.push_back(std::move(m));
    }
    sort_mutations(muts);

    if (!fmt.caps.counters) {
        // A format without counters has to refuse them, not skip the case.
        BOOST_REQUIRE_THROW(write_sstable(env, fmt, ctx, muts), std::exception);
        return;
    }
    verify(env, write_sstable(env, fmt, ctx, muts), muts, counters);
}

//
// Group C: metadata shapes
//

struct metadata_shape {
    sstring name;
    std::function<void(mutation&)> apply;
};

schema_builder metadata_schema_builder() {
    return schema_builder(this_smp_shard_count(), "ks", "metadata")
            .with_column("pk", int32_type, column_kind::partition_key)
            .with_column("ck", int32_type, column_kind::clustering_key)
            .with_column("s", int32_type, column_kind::static_column)
            .with_column("v", int32_type)
            .with_column("w", utf8_type)
            .with_column("m", map_type_impl::get_instance(int32_type, int32_type, true));
}

std::vector<metadata_shape> metadata_shapes() {
    const auto ts = base_timestamp;
    const auto ck = [] (const mutation& m, int32_t i) {
        return clustering_key::from_single_value(*m.schema(), int32_type->decompose(i));
    };
    const auto col = [] (const mutation& m, const char* name) -> const column_definition& {
        return *m.schema()->get_column_definition(name);
    };
    const auto int_cell = [] (api::timestamp_type timestamp, int32_t v) {
        return atomic_cell::make_live(*int32_type, timestamp, int32_type->decompose(v));
    };
    const auto ttl = gc_clock::duration(3600);
    const auto dead = tombstone(ts, base_gc_time);
    const auto older = tombstone(ts - 1, base_gc_time);
    const auto rows = [=] (mutation& m, int32_t from, int32_t to) {
        for (int32_t i = from; i < to; ++i) {
            m.set_clustered_cell(ck(m, i), col(m, "v"), int_cell(ts, i));
        }
    };
    const auto rt = [=] (mutation& m, int32_t from, bound_kind from_kind, int32_t to, bound_kind to_kind, tombstone t) {
        m.partition().apply_row_tombstone(*m.schema(), range_tombstone(ck(m, from), from_kind, ck(m, to), to_kind, t));
    };
    return {
        {"row marker only", [=] (mutation& m) {
            m.partition().apply_insert(*m.schema(), ck(m, 0), ts);
        }},
        {"expiring row marker", [=] (mutation& m) {
            m.partition().clustered_row(*m.schema(), ck(m, 0)).apply(row_marker(ts, ttl, base_gc_time + ttl));
            m.set_clustered_cell(ck(m, 0), col(m, "v"), int_cell(ts, 1));
        }},
        {"dead row marker", [=] (mutation& m) {
            m.partition().clustered_row(*m.schema(), ck(m, 0)).apply(row_marker(dead));
        }},
        {"row tombstone only", [=] (mutation& m) {
            m.partition().apply_delete(*m.schema(), ck(m, 0), dead);
        }},
        {"row tombstone below live cells", [=] (mutation& m) {
            rows(m, 0, 4);
            m.partition().apply_delete(*m.schema(), ck(m, 1), older);
            m.partition().apply_delete(*m.schema(), ck(m, 2), older);
        }},
        {"shadowable row tombstone", [=] (mutation& m) {
            rows(m, 0, 3);
            auto& row = m.partition().clustered_row(*m.schema(), ck(m, 1));
            row.apply(row_marker(ts - 2));
            row.apply(shadowable_tombstone(ts - 1, base_gc_time));
        }},
        {"dead cell", [=] (mutation& m) {
            m.set_clustered_cell(ck(m, 0), col(m, "v"), atomic_cell::make_dead(ts, base_gc_time));
            m.set_clustered_cell(ck(m, 0), "w", data_value("live"), ts);
            m.set_clustered_cell(ck(m, 1), col(m, "v"), atomic_cell::make_dead(ts, base_gc_time));
        }},
        {"expiring cell", [=] (mutation& m) {
            m.set_clustered_cell(ck(m, 0), col(m, "v"), atomic_cell::make_live(*int32_type, ts, int32_type->decompose(1), base_gc_time + ttl, ttl));
            m.set_clustered_cell(ck(m, 0), "w", data_value("not expiring"), ts);
        }},
        {"expired cell", [=] (mutation& m) {
            m.set_clustered_cell(ck(m, 0), col(m, "v"), atomic_cell::make_live(*int32_type, ts, int32_type->decompose(1), base_gc_time - ttl, gc_clock::duration(60)));
        }},
        {"partition tombstone only", [=] (mutation& m) {
            m.partition().apply(dead);
        }},
        {"partition tombstone below live rows", [=] (mutation& m) {
            m.partition().apply(older);
            m.set_static_cell("s", data_value(int32_t(1)), ts);
            rows(m, 0, 4);
        }},
        {"range tombstone only", [=] (mutation& m) {
            rt(m, 2, bound_kind::incl_start, 5, bound_kind::excl_end, dead);
        }},
        {"range tombstones around rows", [=] (mutation& m) {
            rows(m, 0, 12);
            rt(m, 1, bound_kind::incl_start, 3, bound_kind::incl_end, older);
            // Overlaps the previous one, with a different timestamp.
            rt(m, 2, bound_kind::excl_start, 5, bound_kind::excl_end, tombstone(ts - 2, base_gc_time));
            // Adjacent to the previous one.
            rt(m, 5, bound_kind::incl_start, 7, bound_kind::incl_end, older);
            // Bounds which are not rows, and a tombstone newer than the rows it covers.
            rt(m, 20, bound_kind::excl_start, 30, bound_kind::incl_end, tombstone(ts + 1, base_gc_time));
            rt(m, 9, bound_kind::incl_start, 10, bound_kind::incl_end, tombstone(ts + 1, base_gc_time));
        }},
        {"collection tombstone", [=] (mutation& m) {
            collection_mutation_writer w(older);
            for (int32_t k = 0; k < 3; ++k) {
                w.push_back(managed_bytes(int32_type->decompose(k)), atomic_cell::make_live(*int32_type, ts, int32_type->decompose(k), atomic_cell::collection_member::yes));
            }
            m.set_clustered_cell(ck(m, 0), col(m, "m"), std::move(w).finish());
            // Only the tombstone, no cells.
            m.set_clustered_cell(ck(m, 1), col(m, "m"), collection_mutation_writer(dead).finish());
        }},
        {"collection with dead and expiring elements", [=] (mutation& m) {
            collection_mutation_writer w({});
            w.push_back(managed_bytes(int32_type->decompose(int32_t(0))), atomic_cell::make_dead(ts, base_gc_time));
            w.push_back(managed_bytes(int32_type->decompose(int32_t(1))), atomic_cell::make_live(*int32_type, ts, int32_type->decompose(1), base_gc_time + ttl, ttl, atomic_cell::collection_member::yes));
            w.push_back(managed_bytes(int32_type->decompose(int32_t(2))), atomic_cell::make_live(*int32_type, ts, int32_type->decompose(2), atomic_cell::collection_member::yes));
            m.set_clustered_cell(ck(m, 0), col(m, "m"), std::move(w).finish());
        }},
        {"static row only", [=] (mutation& m) {
            m.set_static_cell("s", data_value(int32_t(7)), ts);
        }},
        {"dead static cell", [=] (mutation& m) {
            m.set_static_cell(col(m, "s"), atomic_cell::make_dead(ts, base_gc_time));
            rows(m, 0, 2);
        }},
        {"static row and rows", [=] (mutation& m) {
            m.set_static_cell("s", data_value(int32_t(7)), ts);
            rows(m, 0, 4);
        }},
    };
}

mutation make_metadata_partition(schema_ptr s, int32_t pk, const metadata_shape& shape) {
    mutation m(s, dht::decorate_key(*s, partition_key::from_single_value(*s, int32_type->decompose(pk))));
    shape.apply(m);
    return m;
}

//
// Group E: schema changes
//

// The data of the schema change cases, for any schema which has (some of) the columns.
// `keep` decides which cells the reader is expected to return.
utils::chunked_vector<mutation> make_schema_change_mutations(schema_ptr s,
        std::function<bool(std::string_view column, api::timestamp_type)> keep = [] (std::string_view, api::timestamp_type) { return true; }) {
    const auto col = [&s] (std::string_view name) {
        return s->get_column_definition(to_bytes(name));
    };
    const auto wanted = [&] (std::string_view name, api::timestamp_type ts) {
        return col(name) && keep(name, ts);
    };
    utils::chunked_vector<mutation> muts;
    for (int32_t pk = 0; pk < 4; ++pk) {
        mutation m(s, dht::decorate_key(*s, partition_key::from_single_value(*s, int32_type->decompose(pk))));
        if (const auto ts = base_timestamp + pk; wanted("s", ts)) {
            m.set_static_cell(*col("s"), atomic_cell::make_live(*int32_type, ts, int32_type->decompose(pk)));
        }
        for (int32_t r = 0; r < 6; ++r) {
            const auto ck = clustering_key::from_single_value(*s, int32_type->decompose(r));
            const auto ts = base_timestamp + r;
            // Every row has its marker, so the row exists whichever of its cells survive.
            m.partition().apply_insert(*s, ck, base_timestamp);
            if (wanted("a", ts)) {
                m.set_clustered_cell(ck, *col("a"), atomic_cell::make_live(*int32_type, ts, int32_type->decompose(r)));
            }
            if (wanted("b", ts)) {
                m.set_clustered_cell(ck, *col("b"), atomic_cell::make_live(*col("b")->type, ts, to_bytes(fmt::format("row {}", r))));
            }
            if (col("c")) {
                // The collection tombstone is older than the cells of the row, so it is on the
                // other side of a drop than some of the cells it comes with.
                collection_mutation_writer w(keep("c", ts - 1) ? tombstone(ts - 1, base_gc_time) : tombstone());
                for (int32_t k = 0; k < 3; ++k) {
                    if (keep("c", ts + k)) {
                        w.push_back(managed_bytes(int32_type->decompose(k)),
                                atomic_cell::make_live(*int32_type, ts + k, int32_type->decompose(k), atomic_cell::collection_member::yes));
                    }
                }
                if (!w.empty()) {
                    m.set_clustered_cell(ck, *col("c"), std::move(w).finish());
                }
            }
            if (wanted("u", ts)) {
                // The value written before the user type got its third field.
                const auto old_udt = user_type_impl::get_instance("ks", to_bytes("udt"), {to_bytes("x"), to_bytes("y")}, {int32_type, utf8_type}, false);
                const auto value = old_udt->decompose(make_user_value(old_udt, {data_value(int32_t(r)), data_value("y")}));
                m.set_clustered_cell(ck, *col("u"), atomic_cell::make_live(*col("u")->type, ts, value));
            }
        }
        muts.push_back(std::move(m));
    }
    sort_mutations(muts);
    return muts;
}

struct schema_change {
    sstring name;
    std::function<void(schema_builder&)> alter;
    // Which cells of the original data the reader has to return under the altered schema.
    std::function<bool(std::string_view column, api::timestamp_type)> keep = [] (std::string_view, api::timestamp_type) { return true; };
};

std::vector<schema_change> schema_changes() {
    const auto int_map = map_type_impl::get_instance(int32_type, int32_type, true);
    // Cells written up to this timestamp belong to the dropped incarnation of a column.
    const auto dropped_at = base_timestamp + 2;
    // A column which is gone for good was dropped after all its cells were written: the
    // reader rejects a cell newer than the drop of a column the schema does not have.
    const auto dropped_after_all_writes = base_timestamp + 100;
    const auto newer_than_drop = [] (std::string_view dropped) {
        return [dropped = sstring(dropped)] (std::string_view column, api::timestamp_type ts) {
            return column != dropped || ts > dropped_at;
        };
    };
    return {
        // "aa" sorts between the existing columns, so the ones after it get new ids.
        {"added regular column", [] (schema_builder& sb) { sb.with_column("aa", int32_type); }},
        {"added static column", [] (schema_builder& sb) { sb.with_column("r", int32_type, column_kind::static_column); }},
        {"added collection column", [=] (schema_builder& sb) { sb.with_column("bb", int_map); }},
        {"dropped regular column", [=] (schema_builder& sb) { sb.remove_column("a", dropped_after_all_writes); }},
        {"dropped static column", [=] (schema_builder& sb) { sb.remove_column("s", dropped_after_all_writes); }},
        {"dropped collection column", [=] (schema_builder& sb) { sb.remove_column("c", dropped_after_all_writes); }},
        {"dropped and re-added regular column", [=] (schema_builder& sb) {
            sb.remove_column("a", dropped_at).with_column("a", int32_type);
        }, newer_than_drop("a")},
        {"dropped and re-added static column", [=] (schema_builder& sb) {
            sb.remove_column("s", dropped_at).with_column("s", int32_type, column_kind::static_column);
        }, newer_than_drop("s")},
        {"dropped and re-added collection column", [=] (schema_builder& sb) {
            sb.remove_column("c", dropped_at).with_column("c", int_map);
        }, newer_than_drop("c")},
        {"column type changed to a compatible one", [] (schema_builder& sb) { sb.alter_column_type("b", bytes_type); }},
        {"field added to a user type", [] (schema_builder& sb) {
            sb.alter_column_type("u", user_type_impl::get_instance("ks", to_bytes("udt"),
                    {to_bytes("x"), to_bytes("y"), to_bytes("z")}, {int32_type, utf8_type, int32_type}, false));
        }},
    };
}

//
// Group F: encryption
//

bool data_file_contains(test_env& env, const shared_sstable& sst, std::string_view needle) {
    const auto marker = fmt::format("-{}-", sst->generation());
    for (const auto& entry : std::filesystem::directory_iterator(env.tempdir().path())) {
        const auto name = entry.path().filename().native();
        if (name.find(marker) == std::string::npos || !name.ends_with("-Data.db")) {
            continue;
        }
        std::ifstream in(entry.path(), std::ios::binary);
        const std::string content{std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
        BOOST_REQUIRE(!content.empty());
        return content.find(needle) != std::string::npos;
    }
    BOOST_FAIL("the sstable has no data file");
    return false;
}

// Writes the same recognizable value with and without encryption. The value has to be
// in the data file in the first case, or its absence in the second proves nothing.
void run_plaintext_marker_case(test_env& env, const format_descriptor& fmt, const encryption_options& encryption, read_counters& counters) {
    const sstring marker = "this-value-has-to-be-unreadable-in-the-data-file-0123456789abcdef";
    for (const bool encrypted : {false, true}) {
        const auto ctx = prepare_write(env, fmt, metadata_schema_builder(), {.encryption = encrypted ? &encryption : nullptr});
        const auto& s = ctx.schema;
        utils::chunked_vector<mutation> muts;
        for (int32_t pk = 0; pk < 3; ++pk) {
            mutation m(s, dht::decorate_key(*s, partition_key::from_single_value(*s, int32_type->decompose(pk))));
            for (int32_t r = 0; r < 4; ++r) {
                m.set_clustered_cell(clustering_key::from_single_value(*s, int32_type->decompose(r)), "w", data_value(marker), base_timestamp);
            }
            muts.push_back(std::move(m));
        }
        sort_mutations(muts);
        const auto w = write_sstable(env, fmt, ctx, muts);
        BOOST_REQUIRE_EQUAL(data_file_contains(env, w.sst, marker), !encrypted);
        verify(env, w, muts, counters);
    }
}

//
// Value sizes
//
// Every size is listed here, and every sstable has a payload budget. The sizes are not left to
// a random generator, so that the time and memory the cases take is known in advance.
//

// The payload one sstable of the size cases may carry.
const size_t max_size_case_payload = 1 << 20;

// Sizes which matter whatever the format: around the widths of length prefixes, the largest
// value a 16-bit length can describe, and the size above which values are stored fragmented.
const size_t absolute_size_edges[] = {
    0, 1,
    127, 128,
    16383, 16384,
    65535, 65536,
    128 * 1024 - 1, 128 * 1024, 128 * 1024 + 1,
};

// A serialized key is at most 65535 bytes, and each of its components carries a 16-bit length.
// So this is the largest key of a single component. Keys cannot be empty either.
const size_t max_key_size = 65535 - 2;

struct size_position {
    sstring name;
    // The largest value the position is tested with.
    size_t max_size;
    bool allows_empty;
    // True if all the sized values are rows of one partition, so that a per-partition index sees them.
    bool one_partition;
    std::function<schema_builder()> make_schema;
    // Adds a value of the given size, the i-th of the case.
    std::function<void(schema_ptr, utils::chunked_vector<mutation>&, int32_t i, size_t size)> add;
};

mutation make_size_partition(schema_ptr s, bytes pk) {
    return mutation(s, dht::decorate_key(*s, partition_key::from_single_value(*s, std::move(pk))));
}

std::vector<size_position> size_positions() {
    const auto int_ck = [] (const schema& s, int32_t i) {
        return clustering_key::from_single_value(s, int32_type->decompose(i));
    };
    const auto base = [] (const char* table) {
        return schema_builder(this_smp_shard_count(), "ks", table).with_column("pk", int32_type, column_kind::partition_key);
    };
    // Small partitions on both sides of the sized values, for the range reads.
    const auto neighbours = [=] (schema_ptr s, utils::chunked_vector<mutation>& muts, const char* column) {
        if (!muts.empty()) {
            return;
        }
        for (int32_t pk = 0; pk < 3; ++pk) {
            muts.push_back(make_size_partition(s, int32_type->decompose(pk)));
            if (pk != 1) {
                muts.back().set_clustered_cell(int_ck(*s, 0), to_bytes(column), data_value(make_blob(8, pk)), base_timestamp);
            }
        }
    };
    return {
        {"regular cell", 128 * 1024 + 1, true, true,
            [=] { return base("size_regular").with_column("ck", int32_type, column_kind::clustering_key).with_column("v", bytes_type); },
            [=] (schema_ptr s, utils::chunked_vector<mutation>& muts, int32_t i, size_t size) {
                neighbours(s, muts, "v");
                muts[1].set_clustered_cell(int_ck(*s, i), "v", data_value(make_blob(size, i)), base_timestamp);
            }},
        {"static cell", 128 * 1024 + 1, true, false,
            [=] {
                return base("size_static").with_column("ck", int32_type, column_kind::clustering_key)
                        .with_column("s", bytes_type, column_kind::static_column).with_column("v", bytes_type);
            },
            [=] (schema_ptr s, utils::chunked_vector<mutation>& muts, int32_t i, size_t size) {
                muts.push_back(make_size_partition(s, int32_type->decompose(i)));
                muts.back().set_static_cell("s", data_value(make_blob(size, i)), base_timestamp);
                muts.back().set_clustered_cell(int_ck(*s, 0), "v", data_value(make_blob(8, i)), base_timestamp);
            }},
        {"element of a non-frozen map", 65536, true, true,
            [=] {
                return base("size_map").with_column("ck", int32_type, column_kind::clustering_key)
                        .with_column("m", map_type_impl::get_instance(int32_type, bytes_type, true)).with_column("v", bytes_type);
            },
            [=] (schema_ptr s, utils::chunked_vector<mutation>& muts, int32_t i, size_t size) {
                neighbours(s, muts, "v");
                collection_mutation_writer w({});
                // The sized element sits between two small ones.
                for (int32_t k = 0; k < 3; ++k) {
                    w.push_back(managed_bytes(int32_type->decompose(k)),
                            atomic_cell::make_live(*bytes_type, base_timestamp, make_blob(k == 1 ? size : 3, i + k), atomic_cell::collection_member::yes));
                }
                muts[1].set_clustered_cell(int_ck(*s, i), *s->get_column_definition("m"), std::move(w).finish());
            }},
        {"element of a frozen list", 65536, true, true,
            [=] {
                return base("size_list").with_column("ck", int32_type, column_kind::clustering_key)
                        .with_column("fl", list_type_impl::get_instance(bytes_type, false)).with_column("v", bytes_type);
            },
            [=] (schema_ptr s, utils::chunked_vector<mutation>& muts, int32_t i, size_t size) {
                neighbours(s, muts, "v");
                const auto type = list_type_impl::get_instance(bytes_type, false);
                const auto value = make_list_value(type, {data_value(make_blob(3, i)), data_value(make_blob(size, i)), data_value(make_blob(3, i + 1))});
                muts[1].set_clustered_cell(int_ck(*s, i), *s->get_column_definition("fl"), atomic_cell::make_live(*type, base_timestamp, type->decompose(value)));
            }},
        {"clustering key", max_key_size, false, true,
            [=] { return base("size_ck").with_column("ck", bytes_type, column_kind::clustering_key).with_column("v", bytes_type); },
            [=] (schema_ptr s, utils::chunked_vector<mutation>& muts, int32_t i, size_t size) {
                if (muts.empty()) {
                    for (int32_t pk = 0; pk < 3; ++pk) {
                        muts.push_back(make_size_partition(s, int32_type->decompose(pk)));
                        if (pk != 1) {
                            muts.back().set_clustered_cell(clustering_key::from_single_value(*s, make_blob(8, pk)), "v", data_value(make_blob(8, pk)), base_timestamp);
                        }
                    }
                }
                muts[1].set_clustered_cell(clustering_key::from_single_value(*s, make_blob(size, i)), "v", data_value(make_blob(8, i)), base_timestamp);
            }},
        {"partition key", max_key_size, false, false,
            [=] {
                return schema_builder(this_smp_shard_count(), "ks", "size_pk").with_column("pk", bytes_type, column_kind::partition_key)
                        .with_column("ck", int32_type, column_kind::clustering_key).with_column("v", bytes_type);
            },
            [=] (schema_ptr s, utils::chunked_vector<mutation>& muts, int32_t i, size_t size) {
                muts.push_back(make_size_partition(s, make_blob(size, i)));
                for (int32_t r = 0; r < 2; ++r) {
                    muts.back().set_clustered_cell(int_ck(*s, r), "v", data_value(make_blob(8, i + r)), base_timestamp);
                }
            }},
    };
}

// The sizes a position is tested with: the absolute edges, and the sizes around the units of
// the knobs which are set, one byte below and above one unit and several units.
std::vector<size_t> sizes_for(const size_position& position, const std::vector<std::pair<const boundary_knob*, size_t>>& knob_settings) {
    std::set<size_t> sizes(std::begin(absolute_size_edges), std::end(absolute_size_edges));
    // The largest size the position takes is always there, with its neighbour.
    sizes.insert(position.max_size - 1);
    sizes.insert(position.max_size);
    for (const auto& [knob, unit] : knob_settings) {
        for (const size_t size : {unit - 1, unit, unit + 1, 2 * unit - 1, 2 * unit, 2 * unit + 1, 5 * unit + 1}) {
            sizes.insert(size);
        }
    }
    std::vector<size_t> ret;
    for (const auto size : sizes) {
        if (size <= position.max_size && (size > 0 || position.allows_empty)) {
            ret.push_back(size);
        }
    }
    return ret;
}

// `at_test_value`: the knobs are at the small value the structural cases use, otherwise at their defaults.
void run_size_case(test_env& env, const format_descriptor& fmt, const size_position& position, compression_kind compression,
        bool at_test_value, read_counters& counters) {
    write_options opts{.compression = compression};
    if (at_test_value) {
        for (const auto& knob : fmt.knobs) {
            if (knob.applicable(compression)) {
                opts.knob_settings.emplace_back(&knob, knob.test_value);
            }
        }
    }
    const auto ctx = prepare_write(env, fmt, position.make_schema(), opts);
    const auto sizes = sizes_for(position, opts.knob_settings);
    BOOST_REQUIRE_GE(sizes.size(), 6);
    BOOST_REQUIRE_EQUAL(sizes.back(), position.max_size);

    utils::chunked_vector<mutation> muts;
    size_t payload = 0;
    int32_t i = 0;
    for (const auto size : sizes) {
        position.add(ctx.schema, muts, i++, size);
        payload += size;
    }
    // The budget is checked here, where the sizes are decided, not by a timeout later.
    BOOST_REQUIRE_LE(payload, max_size_case_payload);
    sort_mutations(muts);
    // Values of different sizes are different values: nothing may have collapsed.
    BOOST_REQUIRE_EQUAL(position.one_partition ? count_rows(muts) - 2 : muts.size(), sizes.size());

    const auto w = write_sstable(env, fmt, ctx, muts);
    for (const auto& [knob, unit] : opts.knob_settings) {
        if (knob->spans_partitions || position.one_partition) {
            BOOST_REQUIRE_MESSAGE(!knob->observe_cuts(env, w).empty(), fmt::format("no cuts of {} in the data", knob->name));
        }
    }
    verify(env, w, muts, counters);
}

//
// Tier 2: random exploration
//

// Seeds which found a bug once. They run first, every time.
const uint32_t regression_seeds[] = {
    // A single partition owned by another shard, when the test runs with more than one.
    1901534019,
};

template <typename T>
const T& pick(std::mt19937& engine, const std::vector<T>& values) {
    return values.at(std::uniform_int_distribution<size_t>(0, values.size() - 1)(engine));
}

bool flip(std::mt19937& engine) {
    return std::uniform_int_distribution<int>(0, 1)(engine);
}

// Some of the cells and row markers expire, in the past or in the future. Tombstones always get
// their deletion time from here: left alone, the generator takes it from the clock, and the
// data has to be a function of the seed.
tests::expiry_generator random_expiry_generator() {
    return [] (std::mt19937& engine, tests::timestamp_destination destination) -> std::optional<tests::expiry_info> {
        const bool is_tombstone = destination == tests::timestamp_destination::partition_tombstone
                || destination == tests::timestamp_destination::row_tombstone
                || destination == tests::timestamp_destination::collection_tombstone
                || destination == tests::timestamp_destination::range_tombstone;
        if (!is_tombstone && std::uniform_int_distribution<int>(0, 3)(engine)) {
            return std::nullopt;
        }
        const auto ttl = gc_clock::duration(std::uniform_int_distribution<int>(1, 100'000)(engine));
        const auto offset = gc_clock::duration(std::uniform_int_distribution<int>(-100'000, 100'000)(engine));
        return tests::expiry_info{ttl, base_gc_time + offset};
    };
}

// Random reads, on top of the fixed set verify() does: partition ranges with random bounds, and
// clustering slices of several ranges with random bounds, forward and reversed.
void verify_random_reads(test_env& env, const written_sstable& w, const utils::chunked_vector<mutation>& muts, read_counters& counters,
        std::mt19937& engine) {
    const auto& s = w.schema;
    const auto rev_s = s->make_reversed();
    auto permit = env.make_reader_permit();

    auto read_both = [&] (std::string_view what, schema_ptr query_schema, const dht::partition_range& pr, const query::partition_slice& slice) {
        ++counters.reads;
        auto got = read_validated(w.sst->make_reader(query_schema, permit, pr, slice));
        auto expected = read_validated(make_mutation_reader_from_mutations(query_schema, permit, muts, pr, slice));
        BOOST_TEST_CONTEXT(what) {
            BOOST_REQUIRE_EQUAL(got.size(), expected.size());
            for (size_t i = 0; i < got.size(); ++i) {
                assert_that(got[i]).is_equal_to(expected[i]);
            }
        }
        return expected;
    };

    const auto full_slice = s->full_slice();
    for (int i = 0; i < 4; ++i) {
        auto a = std::uniform_int_distribution<size_t>(0, muts.size() - 1)(engine);
        auto b = std::uniform_int_distribution<size_t>(0, muts.size() - 1)(engine);
        if (a > b) {
            std::swap(a, b);
        }
        // Inclusive on both ends when it is a single partition, so that the range is never empty.
        const bool start_inclusive = a == b || flip(engine);
        const bool end_inclusive = a == b || flip(engine);
        const auto pr = dht::partition_range::make(
                {dht::ring_position(muts[a].decorated_key()), start_inclusive},
                {dht::ring_position(muts[b].decorated_key()), end_inclusive});
        read_both("random partition range", s, pr, full_slice);
    }

    for (int i = 0; i < 4; ++i) {
        const auto& m = pick(engine, std::vector<std::reference_wrapper<const mutation>>(muts.begin(), muts.end())).get();
        std::vector<clustering_key> keys;
        for (const auto& re : m.partition().clustered_rows()) {
            keys.push_back(re.key());
        }
        if (keys.size() < 2) {
            continue;
        }
        // Up to three ranges, in clustering order and not overlapping.
        std::vector<size_t> cuts;
        for (int c = 0; c < 6; ++c) {
            cuts.push_back(std::uniform_int_distribution<size_t>(0, keys.size() - 1)(engine));
        }
        std::ranges::sort(cuts);
        std::vector<query::clustering_range> ranges;
        for (size_t c = 0; c + 1 < cuts.size(); c += 2) {
            if (c > 0 && cuts[c] == cuts[c - 1]) {
                continue;
            }
            if (cuts[c] == cuts[c + 1]) {
                ranges.push_back(query::clustering_range::make_singular(keys[cuts[c]]));
            } else {
                ranges.push_back(query::clustering_range::make({keys[cuts[c]], flip(engine)}, {keys[cuts[c + 1]], flip(engine)}));
            }
        }
        const auto pr = dht::partition_range::make_singular(m.decorated_key());
        const auto slice = partition_slice_builder(*s).with_ranges(ranges).build();
        const auto forward = read_both("random clustering slice", s, pr, slice);
        const auto reversed = read_both("random reversed clustering slice", rev_s, pr, query::reverse_slice(*s, slice));
        // The oracle is given the reversed slice too. Had the slice been reversed wrongly, both
        // readers could agree on the wrong rows.
        BOOST_REQUIRE_EQUAL(count_rows(forward), count_rows(reversed));
    }
}

void do_run_random_iteration(test_env& env, uint32_t seed, case_accounting& accounting);

// One random schema with random data, written and verified with every format under random writer settings.
void run_random_iteration(test_env& env, uint32_t seed, case_accounting& accounting) {
    try {
        do_run_random_iteration(env, seed, accounting);
    } catch (...) {
        // The failure itself can be thousands of lines long, the seed has to be easy to find.
        fmt::print("test_random_schemas: seed {} failed, run it alone with SSTABLE_FORMAT_TEST_SEED={}\n", seed, seed);
        throw;
    }
}

void do_run_random_iteration(test_env& env, uint32_t seed, case_accounting& accounting) {
    std::mt19937 engine(seed);
    auto spec = tests::make_random_schema_specification(
            "ks",
            std::uniform_int_distribution<size_t>(1, 4),
            std::uniform_int_distribution<size_t>(0, 4),
            std::uniform_int_distribution<size_t>(1, 8),
            std::uniform_int_distribution<size_t>(0, 4));
    const tests::random_schema generated(seed, *spec);

    const auto compression = pick(engine, std::vector<compression_kind>(std::begin(all_compression_kinds), std::end(all_compression_kinds)));
    const auto partition_count = std::uniform_int_distribution<size_t>(1, 8)(engine);
    const auto max_rows = pick(engine, std::vector<size_t>{0, 1, 4, 32, 128});
    const auto max_range_tombstones = pick(engine, std::vector<size_t>{0, 1, 8});
    const auto engine_after_shape = engine;
    std::optional<std::pair<size_t, size_t>> data_shape;

    for (const auto& fmt : all_formats()) {
        // Every format gets the same choices.
        engine = engine_after_shape;
        write_options opts{.compression = compression};
        std::string knob_description;
        for (const auto& knob : fmt.knobs) {
            if (!knob.applicable(compression) || !flip(engine)) {
                continue;
            }
            const auto value = pick(engine, std::vector<size_t>{knob.min_value, knob.test_value, knob.test_value * 8});
            opts.knob_settings.emplace_back(&knob, value);
            knob_description += fmt::format(" {}={}", knob.name, value);
        }
        const auto ctx = prepare_write(env, fmt, schema_builder(generated.schema()), opts);
        // The mutations have to be built for the schema the sstable is written with.
        tests::random_schema rs(ctx.schema);

        BOOST_TEST_CONTEXT(fmt::format("random seed {}, format {}, compression {}, knobs:{}, schema:\n{}",
                seed, fmt.name, to_string(compression), knob_description, rs.cql())) {
            const auto muts = tests::generate_random_mutations(
                    seed,
                    rs,
                    tests::default_timestamp_generator(),
                    random_expiry_generator(),
                    std::uniform_int_distribution<size_t>(partition_count, partition_count),
                    std::uniform_int_distribution<size_t>(0, max_rows),
                    std::uniform_int_distribution<size_t>(0, max_range_tombstones)).get();
            BOOST_REQUIRE(!muts.empty());
            // The same seed has to give the same data every time, or the seed printed for a
            // failure does not reproduce it.
            const auto shape = std::pair(muts.size(), count_rows(muts));
            BOOST_REQUIRE(data_shape.value_or(shape) == shape);
            data_shape = shape;
            auto& counters = accounting.of(fmt);
            const auto w = write_sstable(env, fmt, ctx, muts);
            verify(env, w, muts, counters);
            verify_random_reads(env, w, muts, counters, engine);
        }
    }
}

std::optional<uint64_t> get_env_number(const char* name) {
    const char* value = std::getenv(name);
    if (!value) {
        return std::nullopt;
    }
    return std::stoull(value);
}

} // anonymous namespace

SEASTAR_TEST_CASE(test_structural_edges) {
    return test_env::do_with_async([] (test_env& env) {
        case_accounting accounting;
        std::optional<uint64_t> sstables_per_format;
        for (const auto& fmt : all_formats()) {
            auto& counters = accounting.of(fmt);
            uint64_t cases = 0;
            for (const auto compression : all_compression_kinds) {
                for (const auto& knob : fmt.knobs) {
                    if (!knob.applicable(compression)) {
                        continue;
                    }
                    for (const auto& shape : structural_shapes()) {
                        if (shape.needs_spanning_knob && !knob.spans_partitions) {
                            continue;
                        }
                        BOOST_TEST_CONTEXT(fmt::format("format {}, compression {}, knob {}, shape {}", fmt.name, to_string(compression), knob.name, shape.name)) {
                            run_structural_case(env, fmt, knob, compression, shape, counters);
                            ++cases;
                        }
                    }
                    BOOST_TEST_CONTEXT(fmt::format("format {}, compression {}, knob {}, big cell", fmt.name, to_string(compression), knob.name)) {
                        run_big_cell_case(env, fmt, knob, compression, counters);
                        ++cases;
                    }
                }
            }
            // 2 shapes + big cell for the index block under each of 3 compressions,
            // 4 shapes + big cell for the compression chunk under each of 2 compressors.
            BOOST_REQUIRE_EQUAL(cases, 3 * 3 + 2 * 5);
            if (!sstables_per_format) {
                sstables_per_format = counters.sstables;
            }
        }
        accounting.check_and_report("test_structural_edges", *sstables_per_format);
    });
}

SEASTAR_TEST_CASE(test_types_and_values) {
    return test_env::do_with_async([] (test_env& env) {
        case_accounting accounting;
        const auto types = all_tested_types();
        const auto key_types = std::ranges::count_if(types, [] (const tested_type& t) { return t.key_legal; });
        for (const auto& fmt : all_formats()) {
            auto& counters = accounting.of(fmt);
            for (const auto compression : all_compression_kinds) {
                for (const auto& t : types) {
                    if (!t.key_legal) {
                        continue;
                    }
                    for (const bool descending : {false, true}) {
                        BOOST_TEST_CONTEXT(fmt::format("format {}, compression {}, key type {}, descending {}", fmt.name, to_string(compression), t.name, descending)) {
                            run_key_type_case(env, fmt, t, descending, compression, counters);
                        }
                    }
                }
                BOOST_TEST_CONTEXT(fmt::format("format {}, compression {}, cells of all types", fmt.name, to_string(compression))) {
                    run_cells_case(env, fmt, compression, counters);
                }
                BOOST_TEST_CONTEXT(fmt::format("format {}, compression {}, counters", fmt.name, to_string(compression))) {
                    run_counters_case(env, fmt, compression, counters);
                }
            }
        }
        // Two key cases per key type, the cells case and the counters case, under each compression.
        accounting.check_and_report("test_types_and_values", 3 * (2 * key_types + 2));
    });
}

SEASTAR_TEST_CASE(test_metadata_shapes) {
    return test_env::do_with_async([] (test_env& env) {
        case_accounting accounting;
        const auto shapes = metadata_shapes();
        for (const auto& fmt : all_formats()) {
            auto& counters = accounting.of(fmt);
            const auto ctx = prepare_write(env, fmt, metadata_schema_builder(), {});
            // Each shape as the only content of an sstable.
            for (const auto& shape : shapes) {
                BOOST_TEST_CONTEXT(fmt::format("format {}, shape {}, alone", fmt.name, shape.name)) {
                    utils::chunked_vector<mutation> muts;
                    muts.push_back(make_metadata_partition(ctx.schema, 0, shape));
                    verify(env, write_sstable(env, fmt, ctx, muts), muts, counters);
                }
            }
            // All the shapes as neighbours, without and with a per-partition index over them.
            for (const bool with_index : {false, true}) {
                BOOST_TEST_CONTEXT(fmt::format("format {}, all shapes together, with index {}", fmt.name, with_index)) {
                    const auto all_ctx = with_index
                            ? prepare_write(env, fmt, metadata_schema_builder(), {.knob = per_partition_knob(fmt), .knob_at_min = true})
                            : ctx;
                    utils::chunked_vector<mutation> muts;
                    for (size_t i = 0; i < shapes.size(); ++i) {
                        muts.push_back(make_metadata_partition(all_ctx.schema, int32_t(i), shapes[i]));
                    }
                    sort_mutations(muts);
                    verify(env, write_sstable(env, fmt, all_ctx, muts), muts, counters);
                }
            }
        }
        accounting.check_and_report("test_metadata_shapes", shapes.size() + 2);
    });
}

SEASTAR_TEST_CASE(test_schema_changes) {
    return test_env::do_with_async([] (test_env& env) {
        case_accounting accounting;
        const auto changes = schema_changes();
        const auto base_builder = [] {
            return schema_builder(this_smp_shard_count(), "ks", "schema_changes")
                    .with_column("pk", int32_type, column_kind::partition_key)
                    .with_column("ck", int32_type, column_kind::clustering_key)
                    .with_column("s", int32_type, column_kind::static_column)
                    .with_column("a", int32_type)
                    .with_column("b", utf8_type)
                    .with_column("c", map_type_impl::get_instance(int32_type, int32_type, true))
                    .with_column("u", user_type_impl::get_instance("ks", to_bytes("udt"), {to_bytes("x"), to_bytes("y")}, {int32_type, utf8_type}, false));
        };
        for (const auto& fmt : all_formats()) {
            auto& counters = accounting.of(fmt);
            const auto ctx = prepare_write(env, fmt, base_builder(), {});
            const auto written = write_sstable(env, fmt, ctx, make_schema_change_mutations(ctx.schema));
            BOOST_TEST_CONTEXT(fmt::format("format {}, unchanged schema", fmt.name)) {
                verify(env, written, make_schema_change_mutations(ctx.schema), counters);
            }
            for (const auto& change : changes) {
                BOOST_TEST_CONTEXT(fmt::format("format {}, {}", fmt.name, change.name)) {
                    schema_builder sb(ctx.schema);
                    change.alter(sb);
                    const auto altered = sb.build();
                    // The expected mutations are built for the altered schema directly,
                    // not derived from the written ones by product code.
                    const auto expected = make_schema_change_mutations(altered, change.keep);
                    const written_sstable reopened{fmt.reopen(env, written.sst, altered), altered, written.keys, {}};
                    verify(env, reopened, expected, counters);
                }
            }
        }
        accounting.check_and_report("test_schema_changes", changes.size() + 1);
    });
}

SEASTAR_TEST_CASE(test_encryption) {
    tmpdir key_dir;
    auto ext = std::make_shared<db::extensions>();
    auto db_cfg = seastar::make_shared<db::config>(ext);
    // Registers the encryption extensions. No services are needed for a key in a local file.
    auto notify_set = co_await configurable::init_all(*db_cfg, *ext);

    const encryption_options encryption{*ext, (key_dir.path() / "secret_key").native()};
    test_env_config env_cfg;
    env_cfg.file_io_extensions = ext->sstable_file_io_extensions();
    BOOST_REQUIRE(!env_cfg.file_io_extensions.empty());

    std::exception_ptr ex;
    try {
        co_await test_env::do_with_async([&encryption] (test_env& env) {
            case_accounting accounting;
            std::optional<uint64_t> sstables_per_format;
            for (const auto& fmt : all_formats()) {
                // A format which cannot be encrypted needs its own cases, asserting that it refuses.
                BOOST_REQUIRE_MESSAGE(fmt.caps.encryption, fmt::format("format {} does not support encryption", fmt.name));
                auto& counters = accounting.of(fmt);
                BOOST_TEST_CONTEXT(fmt::format("format {}, encrypted, plaintext marker", fmt.name)) {
                    run_plaintext_marker_case(env, fmt, encryption, counters);
                }
                for (const auto compression : {compression_kind::none, compression_kind::lz4}) {
                    BOOST_TEST_CONTEXT(fmt::format("format {}, encrypted, compression {}, cells of all types", fmt.name, to_string(compression))) {
                        run_cells_case(env, fmt, compression, counters, &encryption);
                    }
                    // The cuts of every applicable knob, under encryption.
                    for (const auto& knob : fmt.knobs) {
                        if (!knob.applicable(compression)) {
                            continue;
                        }
                        BOOST_TEST_CONTEXT(fmt::format("format {}, encrypted, compression {}, knob {}, row boundary", fmt.name, to_string(compression), knob.name)) {
                            run_structural_case(env, fmt, knob, compression, structural_shapes().front(), counters, &encryption);
                        }
                    }
                }
                if (!sstables_per_format) {
                    sstables_per_format = counters.sstables;
                }
            }
            // 2 marker sstables, 2 cells sstables, and 4 sstables around the cut for each of 3 knob runs.
            BOOST_REQUIRE_EQUAL(*sstables_per_format, 2 + 2 + 3 * 4);
            accounting.check_and_report("test_encryption", *sstables_per_format);
        }, std::move(env_cfg));
    } catch (...) {
        ex = std::current_exception();
    }
    co_await notify_set.notify_all(configurable::system_state::stopped);
    if (ex) {
        std::rethrow_exception(std::move(ex));
    }
}

// Runs for a time budget rather than a number of iterations. A failure prints the seed;
// set SSTABLE_FORMAT_TEST_SEED to that seed to run it alone, and add it to regression_seeds
// once the bug is fixed. SSTABLE_FORMAT_TEST_RANDOM_SECONDS changes the budget.
SEASTAR_TEST_CASE(test_random_schemas) {
    return test_env::do_with_async([] (test_env& env) {
        case_accounting accounting;
        uint64_t iterations = 0;
        if (const auto seed = get_env_number("SSTABLE_FORMAT_TEST_SEED")) {
            run_random_iteration(env, uint32_t(*seed), accounting);
            ++iterations;
        } else {
            for (const auto seed : regression_seeds) {
                run_random_iteration(env, seed, accounting);
                ++iterations;
            }
            const auto budget = std::chrono::seconds(get_env_number("SSTABLE_FORMAT_TEST_RANDOM_SECONDS").value_or(10));
            const auto deadline = std::chrono::steady_clock::now() + budget;
            // Follows the random seed of the test run, so that a whole run can be repeated too.
            const auto first_seed = tests::random::get_int<uint32_t>();
            fmt::print("test_random_schemas: seeds from {}, for {} seconds\n", first_seed, budget.count());
            do {
                run_random_iteration(env, first_seed + uint32_t(iterations), accounting);
                ++iterations;
            } while (std::chrono::steady_clock::now() < deadline);
        }
        accounting.check_and_report("test_random_schemas", iterations);
    });
}

// The generic mutation source test suite, against every format.
SEASTAR_TEST_CASE(test_conforms_to_mutation_source) {
    return test_env::do_with_async([] (test_env& env) {
        for (const auto& fmt : all_formats()) {
            BOOST_TEST_CONTEXT(fmt::format("format {}", fmt.name)) {
                uint64_t populated = 0;
                run_mutation_source_tests([&] (schema_ptr s, const utils::chunked_vector<mutation>& partitions, gc_clock::time_point query_time) {
                    // The suite may pass several mutations for the same partition, and in any order.
                    std::set<mutation, mutation_decorated_key_less_comparator> merged;
                    for (const auto& m : partitions) {
                        if (auto it = merged.find(m); it == merged.end()) {
                            merged.insert(m);
                        } else {
                            auto node = merged.extract(it);
                            node.value().apply(m);
                            merged.insert(std::move(node));
                        }
                    }
                    const utils::chunked_vector<mutation> muts(merged.begin(), merged.end());
                    // The schema is the suite's, so only the knobs of the writer config apply:
                    // the per-partition index at its smallest setting.
                    auto cfg = fmt.writer_config(env);
                    if (const auto* knob = per_partition_knob(fmt)) {
                        schema_builder unused(s);
                        knob->apply(knob->min_value, compression_kind::none, unused, cfg);
                    }
                    ++populated;
                    return write_sstable(env, fmt, write_context{s, std::move(cfg)}, muts,
                            db_clock::from_time_t(gc_clock::to_time_t(query_time))).sst->as_mutation_source();
                });
                BOOST_REQUIRE_GT(populated, 0);
            }
        }
    });
}

SEASTAR_TEST_CASE(test_value_sizes) {
    return test_env::do_with_async([] (test_env& env) {
        case_accounting accounting;
        const auto positions = size_positions();
        for (const auto& fmt : all_formats()) {
            auto& counters = accounting.of(fmt);
            for (const auto compression : all_compression_kinds) {
                for (const auto& position : positions) {
                    for (const bool at_test_value : {false, true}) {
                        BOOST_TEST_CONTEXT(fmt::format("format {}, compression {}, sized {}, knobs at test value {}",
                                fmt.name, to_string(compression), position.name, at_test_value)) {
                            run_size_case(env, fmt, position, compression, at_test_value, counters);
                        }
                    }
                }
            }
        }
        accounting.check_and_report("test_value_sizes", 3 * positions.size() * 2);
    });
}
