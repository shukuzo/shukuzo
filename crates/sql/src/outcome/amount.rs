use crate::error::external;
use crate::session::Depth;
use datafusion::common::{DataFusionError, Result};
use parity_scale_codec::{Compact, Decode as _};
use scale_info::{PortableRegistry, TypeDef, TypeDefPrimitive};

#[derive(Clone, Copy)]
pub(crate) struct Amount {
    width: Width,
    compact: bool,
}

#[derive(Clone, Copy)]
enum Width {
    U8,
    U16,
    U32,
    U64,
    U128,
}

impl Amount {
    pub(crate) fn declared(registry: &PortableRegistry, mut id: u32) -> Option<Self> {
        let mut compact = false;
        let mut depth = Depth::ROOT;
        loop {
            depth = depth.descend()?;
            let ty = registry.resolve(id)?;
            #[expect(
                clippy::wildcard_enum_match_arm,
                reason = "fees are unsigned integer declarations"
            )]
            match &ty.type_def {
                TypeDef::Primitive(primitive) => {
                    return Some(Self { width: Width::declared(primitive)?, compact });
                }
                TypeDef::Compact(ty) if !compact => {
                    compact = true;
                    id = ty.type_param.id;
                }
                TypeDef::Composite(ty) => {
                    let [member] = ty.fields.as_slice() else { return None };
                    id = member.ty.id;
                }
                TypeDef::Tuple(ty) => {
                    let [member] = ty.fields.as_slice() else { return None };
                    id = member.id;
                }
                _ => return None,
            }
        }
    }

    pub(crate) fn read(self, input: &mut &[u8]) -> Result<u128> {
        if self.compact {
            let Compact(value) = Compact::<u128>::decode(input).map_err(external("fee amount"))?;
            if value > self.width.maximum() {
                return Err(DataFusionError::Execution(String::from(
                    "compact fee amount exceeds its declared unsigned type",
                )));
            }
            return Ok(value);
        }
        self.width.read(input).map_err(external("fee amount"))
    }
}

impl Width {
    fn declared(primitive: &TypeDefPrimitive) -> Option<Self> {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only unsigned integers through 128 bits are amounts"
        )]
        match primitive {
            TypeDefPrimitive::U8 => Some(Self::U8),
            TypeDefPrimitive::U16 => Some(Self::U16),
            TypeDefPrimitive::U32 => Some(Self::U32),
            TypeDefPrimitive::U64 => Some(Self::U64),
            TypeDefPrimitive::U128 => Some(Self::U128),
            _ => None,
        }
    }

    fn maximum(self) -> u128 {
        match self {
            Self::U8 => u128::from(u8::MAX),
            Self::U16 => u128::from(u16::MAX),
            Self::U32 => u128::from(u32::MAX),
            Self::U64 => u128::from(u64::MAX),
            Self::U128 => u128::MAX,
        }
    }

    fn read(self, input: &mut &[u8]) -> core::result::Result<u128, parity_scale_codec::Error> {
        match self {
            Self::U8 => u8::decode(input).map(u128::from),
            Self::U16 => u16::decode(input).map(u128::from),
            Self::U32 => u32::decode(input).map(u128::from),
            Self::U64 => u64::decode(input).map(u128::from),
            Self::U128 => u128::decode(input),
        }
    }
}
