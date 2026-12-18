use core::fmt;

use serde::de::{Error as _, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};
use sp_storage::StorageData;

use crate::chain::input::Raw;

/// The client fields are flattened so genesis can stream directly into its storage map.
#[derive(Serialize)]
pub(crate) struct Spec<Client, State> {
    #[serde(flatten)]
    pub client: Client,
    pub genesis: State,
}

impl<'de> Deserialize<'de> for Spec<Map<String, Value>, Genesis> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(Fields)
    }
}

struct Fields;

impl<'de> Visitor<'de> for Fields {
    type Value = Spec<Map<String, Value>, Genesis>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a chain specification")
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
        let mut client = Map::new();
        let mut genesis = None;
        // Bound: each iteration consumes a field of the chain spec.
        while let Some(key) = map.next_key::<String>()? {
            if key == "genesis" {
                if genesis.is_some() {
                    return Err(M::Error::duplicate_field("genesis"));
                }
                genesis = Some(map.next_value()?);
            } else if client.contains_key(&key) {
                return Err(M::Error::custom(format_args!("duplicate field `{key}`")));
            } else {
                let _ = client.insert(key, map.next_value()?);
            }
        }
        let Some(genesis) = genesis else { return Err(M::Error::missing_field("genesis")) };
        Ok(Spec { client, genesis })
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Genesis {
    Raw(Raw),
    #[serde(rename = "runtimeGenesis")]
    Runtime {
        #[serde(default, with = "sp_core::bytes")]
        code: Vec<u8>,
        #[serde(flatten)]
        settings: Settings,
    },
    StateRootHash(StorageData),
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Settings {
    Config(Value),
    Patch(Value),
}
