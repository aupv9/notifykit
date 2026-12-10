//! The in-memory store against NotifyKit's store contract.

use notifykit_storage_memory::MemoryStore;

notifykit_testkit::store_contract_tests!(MemoryStore::default());
