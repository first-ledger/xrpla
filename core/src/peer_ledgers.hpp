#pragma once
#include "peer.hpp"
#include "peer_relay.hpp"
#include <atomic>
#include <functional>
#include <future>
#include <limits>
#include <map>
#include <mutex>
#include <thread>

namespace xrpla::core {
// Validated ledgers read from the XRPL peer network instead of a node's API. Keeps a few peer
// sessions open (reconnecting, and following the peers full servers suggest) and fetches by
// ledger hash: headers, every transaction with its metadata (the transaction tree), and the
// state objects at given keys (their paths through the account-state tree). Every tree node
// is checked against the hash its parent (or the header) commits to, so a peer can withhold
// data but not alter it (one that sends data that does not check is asked no more than one
// that does not answer); the verifier then checks each ledger as a whole. Requests go out as
// xrpld's own (no request cookie, so each peer charges them) and are spread over the peers:
// a few out to each at once, and never more than keeps what each charges well below where
// xrpld warns.
class PeerLedgers {
    struct Impl;
    std::unique_ptr<Impl> impl_;
public:
    struct Options {
        std::vector<std::string> peers;  // kept connected (reconnected when dropped)
        fs::path identity;               // empty: a new node key
        std::uint32_t network_id = 0;
        unsigned connections = 10;  // as a default xrpld keeps (PeerFinder: 10 outbound)
        // This node's side of each session: what it serves, its crawl setting and newest ledger.
        std::shared_ptr<PeerResponder> responder;
        bool crawl = false, ledger_replay = false;
        std::function<std::optional<std::pair<Bytes, Bytes>>()> closed;
        // Called with each new session (to tell it this node's status).
        std::function<void(PeerSession&)> connected;
        // Where to join the network (empty: mainnet's public hubs, unless `peers` are given).
        // Sessions go first to `peers`, then to peers the network names; the bootstrap
        // endpoints serve only while too few others are known, and once others are, at most
        // `bootstrap_sessions` of them stay (one more gives way every `rebalance`).
        std::vector<std::string> bootstrap;
        unsigned bootstrap_sessions = 1;
        std::chrono::seconds rebalance{60};
        // Only `peers` (or the bootstrap endpoints), never ones other peers name; and this
        // node's address kept out of crawls.
        bool private_mode = false;
        // Validations, proposals and squelches go through it: relayed, and validations counted.
        std::shared_ptr<PeerRelay> relay;
    };
    // Validations and manifests peers relay (serialized STValidation and manifest objects).
    PeerLedgers(Options options, std::function<void(Bytes const&)> on_validation, std::function<void(Bytes const&)> on_manifest);
    ~PeerLedgers();
    // What a fetch's requests are told by whoever started it, read as they go. Cancelled: they
    // stop waiting (for a peer to take them, or for a reply) within 100 ms, give back their
    // slots, and the call throws. Speculative (a ledger no quorum validated yet, its hash only
    // from unsigned announcements): its requests take at most half of what is allowed out at once,
    // to each peer and to all, and of each peer's charge budget, so a fetch a quorum stands
    // behind always finds room however many speculative ones peers make this node start.
    struct Fetch { std::atomic<bool> cancelled{false}, speculative{false}; };
    // The header of the ledger with this hash (checked: it hashes to `hash`). Given the ledger's
    // sequence, peers that say they hold it are asked first.
    Header header(Bytes const& hash, std::uint32_t sequence = 0, Fetch const* fetch = nullptr);
    // The ledger's transactions (tx, metadata) in transaction-tree order, checked against its
    // transaction root.
    std::vector<TransactionRecord> transactions(Header const& header, Fetch const* fetch = nullptr);
    // The objects at `keys` in the ledger's state (empty where none), checked against its
    // account-state root.
    std::vector<Bytes> objects(Header const& header, std::vector<Bytes> const& keys);
    // The ledger's transactions and the objects at the keys `keys_of` names for them, with the
    // top of the state tree (which nearly every ledger changes) fetched while the transactions
    // are: one round of requests fewer than transactions() then objects().
    struct Contents { std::vector<TransactionRecord> transactions; std::vector<Bytes> keys, values; };
    Contents contents(Header const& header, std::function<std::vector<Bytes>(std::vector<TransactionRecord> const&)> const& keys_of,
                      Fetch const* fetch = nullptr);
    // Every object the ledger's state holds differently from `parent` (the verified state of its
    // parent), by comparing the two state trees: only subtrees whose hashes differ are fetched
    // (each node checked against its hash) and their leaves compared by key. Sorted by key; an
    // empty object is one the ledger deleted. Independent of what metadata names.
    std::vector<ObjectRecord> changes(Header const& header, LedgerVerifier const& parent);
    // The hash at least two open peers announced for a ledger they accepted (status messages,
    // sent as each finishes building it, before validations arrive): where fetching may start.
    // Never a reason to trust the ledger.
    std::optional<Bytes> announced(std::uint32_t sequence) const;
    Json status() const;
    // Sends a message to every open session (e.g. this node's status).
    void broadcast(int type, std::string const& payload);
    // Calls `visit` with every open session.
    void visit(std::function<void(PeerSession&)> const& visit) const;
    std::vector<PeerSession::Info> sessions() const;
    // Endpoints to try: configured, suggested by full servers, relayed by peers.
    std::vector<std::string> known() const;
    void learn(std::vector<std::string> const& endpoints);
    NodeIdentity const& identity() const;
};
// A ledger read from peers before its verification: its header, its transactions, and the
// objects they and the ledger's close touched (each read along a path checked against the header).
struct PeerLedger {
    Header header;
    std::vector<TransactionRecord> transactions;
    std::vector<Bytes> keys, values;
};
PeerLedger fetch_peer_ledger(PeerLedgers& peers, Header header, PeerLedgers::Fetch const* fetch = nullptr);
// Near the network's tip, each ledger is fetched from peers as soon as a quorum validates it,
// while the ones before it are still being fetched or verified: a ledger takes longer to fetch
// than the network takes to close the next, so one at a time the follower would fall behind and
// publish in bursts. Batches then commit the fetched ledgers in order, usually one at a time.
// A fetch is of a ledger by its hash: the first trusted validations of a ledger may name a hash
// the quorum does not follow (a dissenting validator's), and peers do not answer for a ledger
// they lack, so such a fetch can take a minute to fail. Each runs on a thread of its own, and one
// no longer wanted is cancelled, never waited for: its requests give back their slots and its
// thread ends within moments (joined once it has, or when the PeerAhead goes); the hash the
// quorum validated is fetched beside it.
// Fetches started before a quorum (start by hash) are speculative and bounded: one per ledger
// (a new hash cancels the one before), a few hashes per ledger and a few at once, each by where
// its hash came from. Peers' announcements are unsigned (any two peers can make them up and
// change them at will): their fetches have their own budget, and their requests are kept to
// their share of the peers (PeerLedgers::Fetch). The first trusted validations are signed by
// validators on the list: theirs is a budget of its own, which announcements cannot use up, and
// such a fetch outranks one from announcements (it cancels it, and is never cancelled by one).
// Fetches a quorum stands behind (settle, start by header) are never bounded here: capping them
// would hand the stall to whoever makes up announcements. Once a ledger has one, nothing is
// speculated on it.
class PeerAhead {
public:
    enum class Source { announced, validated, quorum };  // in rank order
    // Threads (cancelled ones still ending included), and hashes per ledger until it is
    // committed or the PeerAhead cleared, of each speculative source.
    static constexpr std::size_t announced_workers = 8, validated_workers = 4;
    static constexpr unsigned announced_hashes = 4, validated_hashes = 3;
    PeerAhead() = default;
    PeerAhead(PeerAhead const&) = delete;
    PeerAhead& operator=(PeerAhead const&) = delete;
    // Fetches still running then use the peers: they are cancelled and end before it does.
    ~PeerAhead();
    // Speculative, `hash` for `seq` before a quorum validated it, as `source` (announced or
    // validated) names it: false when it is not (or no longer) being fetched, as the bounds
    // above or a fetch of higher rank refuse it.
    bool start(PeerLedgers& peers, std::uint32_t seq, std::string const& hash, Source source);
    // A ledger whose header is already known (and checked): its contents only.
    std::shared_future<PeerLedger> start(PeerLedgers& peers, Header const& header);
    // `seq` by the hash a quorum validated, the fetches started on any other cancelled.
    void settle(PeerLedgers& peers, std::uint32_t seq, std::string const& hash);
    bool started(std::uint32_t seq);
    bool started(std::uint32_t seq, std::string const& hash);
    std::optional<std::shared_future<PeerLedger>> get(std::uint32_t seq, std::string const& hash);
    // The last of the ledgers after `first` (whose hash is `hash`) up to `limit` already fetched
    // as a chain from it, each the fetch whose header names the one before as its parent, and
    // that last one's hash. Only ledgers fetched join: `first` is the batch's to wait for.
    std::pair<std::uint32_t, std::string> ready_through(std::uint32_t first, std::string hash, std::uint32_t limit);
    // Fetches no longer needed (committed), or all of them after a failed batch: cancelled, and
    // started again when wanted.
    void forget_through(std::uint32_t seq);
    void clear() { forget_through(std::numeric_limits<std::uint32_t>::max()); }
    // Threads not yet ended: all, and those of each speculative source.
    struct Running { std::size_t all = 0, announced = 0, validated = 0; };
    Running running();
private:
    // A fetch: what its requests are told, and the source it now stands for (raised, never
    // lowered, when a higher-ranked one wants the same hash).
    struct Task { PeerLedgers::Fetch fetch; std::atomic<Source> source{Source::quorum}; std::atomic<bool> done{false}; void raise(Source to); };
    struct Entry { std::shared_future<PeerLedger> future; std::shared_ptr<Task> task; };
    struct Worker { std::thread thread; std::shared_ptr<Task> task; };
    Entry const* find(std::uint32_t seq, std::string const& hash) const;
    std::shared_future<PeerLedger> launch(PeerLedgers& peers, std::uint32_t seq, std::string const& hash, std::optional<Header> known, Source source);
    static bool failed(std::shared_future<PeerLedger> const& fetch);
    void reap();
    std::mutex mutex_;
    std::map<std::uint32_t, std::map<std::string, Entry>> fetching_;  // seq -> hash -> fetch
    std::map<std::uint32_t, std::pair<unsigned, unsigned>> hashes_;   // seq -> fetches started from announcements, from validations
    std::vector<Worker> workers_;
};
}
