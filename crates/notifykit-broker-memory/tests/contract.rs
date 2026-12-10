//! The in-memory broker against NotifyKit's broker contract. Its "nodes"
//! are clones sharing one in-process bus.

use notifykit_broker_memory::MemoryBroker;
use notifykit_testkit::{BrokerCluster, async_trait};

struct Bus(MemoryBroker);

#[async_trait]
impl BrokerCluster for Bus {
    type Broker = MemoryBroker;

    async fn node(&self) -> MemoryBroker {
        self.0.clone()
    }
}

notifykit_testkit::broker_contract_tests!(Bus(MemoryBroker::new(1024)));
