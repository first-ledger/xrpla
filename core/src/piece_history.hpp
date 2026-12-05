#pragma once
#include "history.hpp"
#include <xrpla/core/operations.hpp>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <exception>
#include <functional>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <string_view>
#include <vector>

namespace xrpla::core {
// A hash of a 32-byte key (an object key, a transaction or ledger hash, an NFT ID, a padded
// account), all of it mixed with a key drawn per process: such keys share long prefixes (a book's
// quality directories their first 24 bytes, an owner's NFT pages 20), and clients choose the keys
// they ask about, so neither a prefix nor a fixed hash may decide a bucket. PieceHistory's
// newest-version shards and LiveHistory's tail indexes are keyed by it.
struct SeededKeyHash {
    template<class Byte> std::size_t operator()(std::array<Byte, 32> const& k) const {
        static_assert(sizeof(Byte) == 1);
        std::uint64_t h = seed();
        for (std::size_t i = 0; i < k.size(); i += 8) {
            std::uint64_t word; std::memcpy(&word, k.data() + i, 8);
            h ^= word; h *= 0xBF58476D1CE4E5B9ull; h ^= h >> 31;  // splitmix64's finaliser, per word
        }
        h *= 0x94D049BB133111EBull; h ^= h >> 29;
        return static_cast<std::size_t>(h);
    }
    static std::uint64_t seed() {
        static std::uint64_t const value = std::random_device{}() * 0x9E3779B97F4A7C15ull ^ std::random_device{}();
        return value;
    }
};
// Whether a set of 32-byte keys may hold a key: a split-block Bloom filter, 12 bits per key (about
// 0.5% of absent keys pass). PieceHistory keeps one per range over its object table's keys, so a
// key unchanged since a read's snapshot skips the ranges after it instead of searching each table
// (Impl::newest_below). Never wrong about a key it holds. Keys of another width are not added and
// always pass. Seeded (SeededKeyHash): clients choose the keys they ask about, and a key passed
// wrongly costs only the search a filter saves.
class KeyFilter {
    std::vector<std::array<std::uint64_t, 8>> blocks_;
    static std::uint64_t hash(std::string_view key) {
        std::array<char, 32> k; std::memcpy(k.data(), key.data(), k.size());
        return SeededKeyHash{}(k);
    }
    std::array<std::uint64_t, 8>& block(std::uint64_t h) { return blocks_[static_cast<std::size_t>((static_cast<unsigned __int128>(h) * blocks_.size()) >> 64)]; }
    std::array<std::uint64_t, 8> const& block(std::uint64_t h) const { return const_cast<KeyFilter*>(this)->block(h); }
    // One bit in each of the block's eight words, from bits of the hash the block choice used least.
    static std::uint64_t bits(std::uint64_t h) { h ^= h >> 29; return h * 0xBF58476D1CE4E5B9ull; }
public:
    static constexpr std::uint64_t bits_per_key = 12;
    // `keys` keys (for the size), each handed to the callback `each` takes.
    template<class Each> KeyFilter(std::uint64_t keys, Each const& each) : blocks_(std::max<std::uint64_t>(1, (keys * bits_per_key + 511) / 512)) {
        each([this](std::string_view key) {
            if (key.size() != 32) return;
            auto h = hash(key); auto g = bits(h); auto& b = block(h);
            for (unsigned i = 0; i < 8; ++i) b[i] |= std::uint64_t(1) << ((g >> (6 * i)) & 63);
        });
    }
    bool may_hold(std::string_view key) const {
        if (key.size() != 32) return true;
        auto h = hash(key); auto g = bits(h); auto const& b = block(h);
        for (unsigned i = 0; i < 8; ++i) if (!(b[i] & (std::uint64_t(1) << ((g >> (6 * i)) & 63)))) return false;
        return true;
    }
    std::size_t bytes() const { return sizeof(*this) + blocks_.capacity() * sizeof(blocks_[0]); }
};
// The work one key listing may do: the object table records and snapshot keys it looks at, live or
// not. A listing walks every key any range since its base snapshot ever held between its bounds
// until it has `limit` that exist, and a busy book's range holds millions of price levels long
// gone (the query index cannot skip them: PieceHistory::keys_between). Past this many the request
// fails with tooBusy (rpc::Failure) rather than answering with part of the keys, which a caller
// could not tell from all of them: book_offers, ledger_data and successors must be xrpld's. Real
// listings do walk that far: mainnet's XRP/CNY.RippleFox book at ledger 52,768,795, read from the
// first snapshot, examines over 33 million records (18 s cold). So the bound is 2^30 (about a
// billion records, minutes of walking): far past any listing history holds, and still an end to
// one that would otherwise walk without one. One walk may span several calls: LiveHistory's merge
// of the base and its tail passes its own.
// A walk also has a deadline, so one request cannot hold a thread for the minutes its record
// budget allows: 60 s from its start, past which it fails with the same tooBusy. The clock is
// read once every `check_every` records spent (a record costs well under a microsecond; reading
// the clock each time would be a large part of a walk), so a walk overruns its deadline by at
// most that many records. The longest real listing above (18 s) is well within it.
struct KeyWalk {
    static constexpr std::uint64_t budget = std::uint64_t(1) << 30;
    static constexpr std::uint64_t check_every = 65536;
    static constexpr std::chrono::seconds time{60};
    std::uint64_t left = budget;
    std::chrono::steady_clock::time_point deadline = std::chrono::steady_clock::now() + time;
    std::uint64_t until_check = check_every;  // records left before the clock is read again
    // A refused step charges nothing.
    void spend(std::uint64_t n = 1) {
        if (n > left) exhausted();
        if (n >= until_check) {
            if (std::chrono::steady_clock::now() >= deadline) exhausted();
            until_check = check_every;
        } else until_check -= n;
        left -= n;
    }
    [[noreturn]] static void exhausted();  // throws rpc::Failure{tooBusy}
};
// Serves the History read surface straight from a piece cache written by
// `piece_client.py sync`: the signed selection (catalog, base snapshot, ranges),
// the compressed containers, and the XQIX query index next to them.
class PieceHistory : public History {
    struct Impl;
    std::unique_ptr<Impl> impl_;
public:
    explicit PieceHistory(fs::path const& cache);
    ~PieceHistory() override;
    Json status() const override;
    std::optional<std::uint32_t> baseline_ledger() const override;
    std::optional<std::pair<std::uint32_t, std::uint32_t>> served_ledgers() const override;
    Bytes header(std::uint32_t sequence) const override;
    std::uint32_t ledger_sequence(Bytes const& hash) const override;
    Bytes object(Bytes const& key, std::uint32_t sequence) const override;
    std::optional<std::pair<std::uint32_t, Bytes>> deleted_object(Bytes const& key, std::uint32_t sequence) const override;
    Json object_page(std::uint32_t sequence, std::string const& marker, unsigned limit, bool binary = false) const override;
    // As above, its key listing charged to `walk` (a caller merging several pages: LiveHistory).
    Json object_page(std::uint32_t sequence, std::string const& marker, unsigned limit, bool binary, KeyWalk& walk) const;
    Json history_page(std::string const& column, Bytes const& key, std::uint32_t first,
        std::uint32_t last, unsigned limit, bool forward, Json const& marker) const override;
    Json transaction(Bytes const& hash, bool binary = false) const override;
    std::vector<Bytes> ledger_transactions(std::uint32_t sequence) const override;
    LedgerRecord ledger_record(std::uint32_t sequence) const override;
    std::vector<TransactionRecord> ledger_transaction_records(std::uint32_t sequence) const override;
    Json nft(Bytes const&, std::uint32_t) const override;
    std::vector<Json> nfts(std::vector<Bytes> const& ids, std::uint32_t sequence) const override;
    bool has_nft_state() const override;
    std::optional<std::vector<Bytes>> mpt_holders(Bytes const& issuance, Bytes const& after, unsigned limit) const override;
    std::optional<std::vector<Bytes>> nfts_by_issuer(Bytes const& issuer, std::optional<std::uint32_t> taxon, Bytes const& after, unsigned limit) const override;
    void prefetch(std::vector<Bytes> const&, std::uint32_t) const override;
    std::vector<Bytes> objects(std::vector<Bytes> const&, std::uint32_t) const override;
    bool prefetches() const override { return true; }
    bool lists_keys() const override { return true; }
    // Opens the newest `segments` segments of the last range (their codec dictionaries).
    void warm(unsigned segments) const;
    std::vector<Bytes> keys_between(std::uint32_t, Bytes const&, Bytes const&, unsigned) const override;
    // As above, the records looked at charged to `walk` (tooBusy once it is spent).
    std::vector<Bytes> keys_between(std::uint32_t, Bytes const&, Bytes const&, unsigned, KeyWalk& walk) const;
    std::optional<std::vector<Bytes>> book_directories(std::uint32_t, Bytes const&, Bytes const&, unsigned) const override;
    Json cache_stats() const override;
    // Gives back what this history's decode caches hold, now that a newer history of the same
    // cache directory (open_piece_history) serves in its place and shares its memory budget. It
    // still answers the requests that hold it, caching only within room the budget has left.
    void retire() const;
    // Takes over what `replaced` (the history this one replaces, of the same cache directory and
    // budget) caches of the ranges and snapshots both select; the rest stays for retire().
    void adopt(PieceHistory const& replaced) const;
};
bool is_piece_cache(fs::path const&);
// Applies to piece histories opened afterwards: a memory budget split across decoded pages
// (30%), open segments (60%, about 150 MB each) and snapshot blocks (10%).
void configure_piece_caches(std::size_t megabytes, unsigned warm_segments);
// A cache's share of a lowered budget. `configured` is its share of `full`; the result is the
// same fraction of `tight`. The product does not fit in 64 bits (a 64 GiB budget lowered to
// 56 GiB), so this multiplies in 128 bits.
std::size_t cache_share(std::size_t configured, std::size_t full, std::size_t tight);
// The avg10 of a PSI memory file (/proc/pressure/memory, a cgroup's memory.pressure): the percent
// of the last 10 s in which some task, or every task, stalled on memory. nullopt: not a PSI file.
struct MemoryStall {
    double some = 0, full = 0;
};
std::optional<MemoryStall> parse_memory_pressure(std::string_view text);
// A server reading segment files makes the kernel reclaim page cache, which shows as short
// stalls on a healthy host: these are the stalls that count as pressure. A shrinking cache reads
// more from disk, so counting the small ones would feed on itself.
inline constexpr double memory_stall_some_percent = 10, memory_stall_full_percent = 2;
bool stall_is_pressure(MemoryStall);
// Pages swapped in between two samples (10 s) that count as pressure: 4 MiB with 4 KiB pages. A
// few pages are an idle process waking, not the host short of memory.
inline constexpr std::uint64_t swap_in_pressure_pages = 1024;
// What a cgroup has left: its limit less its working set, the usage less the inactive file pages
// that reclaim takes first. Page cache counts in a cgroup's usage, and a process reading files
// keeps that usage near the limit, so usage alone would read as no room at all.
std::uint64_t cgroup_headroom(std::uint64_t limit, std::uint64_t usage, std::uint64_t inactive_file);
// One observation of host memory. `available` is bytes still free, or 0 when it could not be
// read: MemAvailable, or the smallest cgroup_headroom of the process's memory cgroup and its
// ancestors with a limit (v2 memory.max or memory.high; v1 memory.limit_in_bytes) when that is
// smaller. `pressured` is a cgroup at its limit, a stall_is_pressure (the cgroup's
// memory.pressure or /proc/pressure/memory), or swap_in_pressure_pages swapped in since the
// previous sample. Swap that is only occupied is not pressure: Linux keeps those pages until
// they are touched or their process exits.
struct HostMemory {
    std::uint64_t available = 0;
    bool pressured = false;
};
// The decode cache's budget. `configured` is what the operator asked for. `active` is what the
// caches are held to now. `ceiling` is the most `active` may grow back to. While `pressured`, or
// while under 6 GiB is available, `active` steps down (by an eighth, at least 1 GiB, or by what
// available memory is short of 6 GiB when that is more, and not below 16 GiB or below
// `configured` when that is smaller) and that size becomes the ceiling.
// After 30 observations with no pressure and at least 16 GiB available, the ceiling rises by
// 1 GiB, and `active` follows it, never past `configured`. A budget of 16 GiB or less does not
// move, so the default (a quarter of memory, at most 64 GiB) changes only on a machine with more
// than 64 GiB of RAM, or when the operator sets a cache above 16 GiB.
struct CachePressure {
    std::uint64_t configured = 0, active = 0, ceiling = 0;
    unsigned calm = 0;
};
CachePressure cache_pressure_step(CachePressure state, HostMemory mem);
// Holds every open piece cache to `bytes` (at most its configured budget) and sheds what is over.
void apply_piece_cache_limit(std::size_t bytes);
// Once, from serve: steps the budget from host memory every 10 s.
void watch_piece_cache_pressure();
// One shared instance per cache directory, reopened when the selection changes.
std::shared_ptr<PieceHistory const> open_piece_history(fs::path const&);
// index_pieces (operations.hpp) builds or checks the local indexes of every range in a piece cache.
// EnableAmendment, SetFee and UNLModify (TransactionType 100-102, read by type code): the only
// transactions whose IDs can repeat (an identical vote in two flag ledgers). Every backend
// answers such an ID with its earliest ledger, as xrpld.
bool pseudo_transaction(std::string_view transaction);
// The NFToken IDs whose nft_history lists a transaction, as Clio 2.8 lists them (piece_index.cpp):
// what the Store's nft_tx index, the query index's NFT postings and the tail's hold.
std::set<Bytes> nft_ids(TransactionRecord const&);
// A token's owner (base58) and URI (hex) as the Store's nft index records them.
struct NftState {
    std::string owner, uri;
    bool burned = false;
    bool operator==(NftState const&) const = default;
};
// Where a transaction leaves an NFToken: on a page (its owner and URI), burned (the last
// page it was on), or nullopt when the transaction changed no page holding it.
std::optional<NftState> nft_change(TransactionRecord const&, Bytes const& id);
// nft_change for every token the transaction's NFTokenPage nodes hold, from one parse.
std::map<Bytes, NftState> nft_changes(TransactionRecord const&);
// 16 bytes identifying an NftState, stored in the query index's NFT state table: 8 of its owner
// and burned flag (a change of either starts nft_info's ledger_index, as in Clio; a URI change
// alone does not), then 8 of the owner, URI and burned flag.
Bytes nft_fingerprint(NftState const&);
constexpr std::size_t nft_holder_print = 8;
// The tokens on a serialized NFTokenPage: ID and URI.
std::vector<std::pair<Bytes, std::string>> page_tokens(std::string_view page);
// An MPToken object's issuance ID (24 bytes) and holder AccountID (20); nothing for other objects.
std::optional<std::pair<Bytes, Bytes>> mptoken_holder(std::string_view object);
// A token's issuer (20 bytes) and its NFTs-by-issuer entry (piece_format.hpp, XQOX kind 2).
std::pair<Bytes, Bytes> nft_issuer_entry(Bytes const& id);
// Runs `tasks` on the calling thread and up to `most` - 1 threads of the shared pool piece reads
// load on; returns the first failure once all have run.
std::exception_ptr run_loads(std::vector<std::function<void()>> const& tasks, std::size_t most);
}
