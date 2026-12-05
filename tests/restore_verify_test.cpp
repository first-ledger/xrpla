// A restore into xrpld's RocksDB layout commits a window only once the replay has verified it
// (audit F5): a last ledger whose transactions do not match its header leaves no receipt naming
// it, and a rerun verifies it again and fails, rather than finishing what it never verified.
#include "core_fixture.hpp"
#include "../core/src/store.hpp"
#include <xrpla/core/operations.hpp>
#include <gtest/gtest.h>
#include <rocksdb/db.h>
#include <sqlite3.h>
#include <chrono>
#include <cstdlib>
#include <fstream>

using namespace xrpla;
using namespace xrpla::core;
namespace r = ::xrpl;
namespace {
// Rewrites a closed store's row: `key` in column `column` (a corrupted local store).
void put_row(fs::path const& path, std::string const& column, std::string const& key, std::string const& value) {
    std::vector<std::string> names;
    ASSERT_TRUE(rocksdb::DB::ListColumnFamilies({}, path.string(), &names).ok());
    std::vector<rocksdb::ColumnFamilyDescriptor> columns;
    for (auto const& name : names) columns.emplace_back(name, rocksdb::ColumnFamilyOptions());
    std::vector<rocksdb::ColumnFamilyHandle*> handles; rocksdb::DB* db = nullptr;
    ASSERT_TRUE(rocksdb::DB::Open(rocksdb::DBOptions(), path.string(), columns, &handles, &db).ok());
    for (std::size_t i = 0; i < names.size(); ++i)
        if (names[i] == column) {
            std::string old;
            EXPECT_TRUE(db->Get({}, handles[i], key, &old).ok());
            EXPECT_EQ(old.size(), value.size());
            EXPECT_TRUE(db->Put({}, handles[i], key, value).ok());
        }
    for (auto handle : handles) db->DestroyColumnFamilyHandle(handle);
    delete db;
}
std::string max_ledger(fs::path const& db_path) {
    sqlite3* db = nullptr; std::string out = "none";
    if (sqlite3_open_v2(db_path.string().c_str(), &db, SQLITE_OPEN_READONLY, nullptr) != SQLITE_OK) { sqlite3_close(db); return out; }
    sqlite3_stmt* s = nullptr;
    if (sqlite3_prepare_v2(db, "SELECT max(LedgerSeq) FROM Ledgers", -1, &s, nullptr) == SQLITE_OK && sqlite3_step(s) == SQLITE_ROW && sqlite3_column_type(s, 0) != SQLITE_NULL)
        out = std::to_string(sqlite3_column_int64(s, 0));
    sqlite3_finalize(s); sqlite3_close(db);
    return out;
}
Json receipt(fs::path const& output) { std::ifstream in(output / "xrpla-import.json"); return Json::parse(in); }
}

TEST(RestoreVerify, ARocksdbRestoreNeverCommitsOrFinishesALedgerTheReplayRefuses) {
    ::unsetenv("XRPLA_RESTORE_VERIFIER");  // the replay, the default verifier
    auto dir = fs::temp_directory_path() / ("xrpla-restore-verify-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    fs::create_directories(dir);
    fixture::Evolving chain(5, 4);
    auto const& last = chain.ledgers.back();
    {
        LedgerVerifier verifier; chain.seed(verifier);
        Store store(dir / "store", true);
        store.initialize(verifier, Range{chain.ledgers.front().sequence, last.sequence});
        for (auto const& ledger : chain.ledgers) ASSERT_TRUE(store.append(verifier.apply(ledger)));
    }
    // The last ledger's stored metadata claims another result; its header is untouched, so its
    // transaction tree no longer matches it.
    auto tx = last.transactions.at(0);
    r::STObject meta(r::SerialIter(tx.metadata.data(), tx.metadata.size()), r::sfMetadata);
    meta.setFieldU8(r::sfTransactionResult, 101);
    auto forged = fixture::serialized(meta);
    auto size = static_cast<std::uint32_t>(tx.transaction.size());
    std::string value;
    for (auto n : {last.sequence, size}) for (int i = 3; i >= 0; --i) value += static_cast<char>((n >> (8 * i)) & 255);
    value += tx.transaction + forged;
    put_row(dir / "store", "tx", index_transactions(last).at(0).hash, value);

    auto output = dir / "rippled";
    ImportOptions options{dir, output, "", "rocksdb"};
    auto refused = [&](char const* run) {
        SCOPED_TRACE(run);
        try { import_rippled(options); ADD_FAILURE() << "the forged ledger was restored"; }
        catch (std::exception const& e) { EXPECT_NE(std::string(e.what()).find("root mismatch"), std::string::npos) << e.what(); }
        auto found = receipt(output);
        EXPECT_FALSE(found.contains("last")) << found.dump();  // no window committed
        EXPECT_FALSE(found.value("finished", false));
        EXPECT_FALSE(fs::exists(output / "rippled.cfg"));
        EXPECT_EQ(max_ledger(output / "ledger.db"), "none");  // the window's rows rolled back
    };
    refused("first run");
    refused("rerun");
    // A receipt 0.5.0 left: it named the forged ledger, its window committed before the replay
    // failed. Without the mark that its windows were verified, a rerun starts over and verifies.
    auto older = receipt(output);
    older.erase("verified_windows");
    auto header = decode_header(last.header);
    older["last"] = last.sequence; older["last_hash"] = header.hash; older["last_header"] = to_hex(header.raw);
    { std::ofstream out(output / "xrpla-import.json", std::ios::binary | std::ios::trunc); out << older.dump(); }
    refused("rerun from an older receipt");
    fs::remove_all(dir);
}
