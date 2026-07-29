use alloy::primitives::{Address, B256, U256};
use alloy::sol;
use alloy::sol_types::SolEvent;

// Aave V3 Pool contract events (v3.3+)
// Reference: https://github.com/aave-dao/aave-v3-origin/blob/main/src/contracts/interfaces/IPool.sol
sol! {
    #[allow(missing_docs)]
    #[derive(Debug)]

    /// Emitted when supply happens
    event Supply(
        address indexed reserve,
        address user,
        address indexed onBehalfOf,
        uint256 amount,
        uint16 indexed referralCode
    );

    /// Emitted when withdraw happens
    event Withdraw(
        address indexed reserve,
        address indexed user,
        address indexed to,
        uint256 amount
    );

    /// Emitted when borrow happens
    event Borrow(
        address indexed reserve,
        address user,
        address indexed onBehalfOf,
        uint256 amount,
        uint8 interestRateMode,
        uint256 borrowRate,
        uint16 indexed referralCode
    );

    /// Emitted when repay happens
    event Repay(
        address indexed reserve,
        address indexed user,
        address indexed repayer,
        uint256 amount,
        bool useATokens
    );

    /// Emitted when liquidation happens
    event LiquidationCall(
        address indexed collateralAsset,
        address indexed debtAsset,
        address indexed user,
        uint256 debtToCover,
        uint256 liquidatedCollateralAmount,
        address liquidator,
        bool receiveAToken
    );

    /// Emitted when bad debt is burned and a reserve deficit is created (v3.3+)
    event DeficitCreated(
        address indexed user,
        address indexed debtAsset,
        uint256 amountCreated
    );
}

#[derive(Debug, Clone)]
pub enum V3Event {
    Supply {
        reserve: Address,
        on_behalf_of: Address,
        amount: U256,
    },
    Withdraw {
        reserve: Address,
        user: Address,
        amount: U256,
    },
    Borrow {
        reserve: Address,
        on_behalf_of: Address,
        amount: U256,
    },
    Repay {
        reserve: Address,
        user: Address,
        amount: U256,
        use_atokens: bool,
    },
    LiquidationCall {
        collateral_asset: Address,
        debt_asset: Address,
        user: Address,
        debt_to_cover: U256,
        liquidated_collateral_amount: U256,
        liquidator: Address,
    },
    DeficitCreated {
        user: Address,
        debt_asset: Address,
        amount_created: U256,
    },
}

impl V3Event {
    pub fn signatures() -> Vec<B256> {
        vec![
            Supply::SIGNATURE_HASH,
            Withdraw::SIGNATURE_HASH,
            Borrow::SIGNATURE_HASH,
            Repay::SIGNATURE_HASH,
            LiquidationCall::SIGNATURE_HASH,
            DeficitCreated::SIGNATURE_HASH,
        ]
    }

    pub fn decode(log: &alloy::rpc::types::Log) -> Option<Self> {
        let topic0 = log.topic0()?;
        let prim_log = &log.inner;

        if topic0 == &Supply::SIGNATURE_HASH {
            let decoded = Supply::decode_log(prim_log).ok()?;
            Some(V3Event::Supply {
                reserve: decoded.data.reserve,
                on_behalf_of: decoded.data.onBehalfOf,
                amount: decoded.data.amount,
            })
        } else if topic0 == &Withdraw::SIGNATURE_HASH {
            let decoded = Withdraw::decode_log(prim_log).ok()?;
            Some(V3Event::Withdraw {
                reserve: decoded.data.reserve,
                user: decoded.data.user,
                amount: decoded.data.amount,
            })
        } else if topic0 == &Borrow::SIGNATURE_HASH {
            let decoded = Borrow::decode_log(prim_log).ok()?;
            Some(V3Event::Borrow {
                reserve: decoded.data.reserve,
                on_behalf_of: decoded.data.onBehalfOf,
                amount: decoded.data.amount,
            })
        } else if topic0 == &Repay::SIGNATURE_HASH {
            let decoded = Repay::decode_log(prim_log).ok()?;
            Some(V3Event::Repay {
                reserve: decoded.data.reserve,
                user: decoded.data.user,
                amount: decoded.data.amount,
                use_atokens: decoded.data.useATokens,
            })
        } else if topic0 == &LiquidationCall::SIGNATURE_HASH {
            let decoded = LiquidationCall::decode_log(prim_log).ok()?;
            Some(V3Event::LiquidationCall {
                collateral_asset: decoded.data.collateralAsset,
                debt_asset: decoded.data.debtAsset,
                user: decoded.data.user,
                debt_to_cover: decoded.data.debtToCover,
                liquidated_collateral_amount: decoded.data.liquidatedCollateralAmount,
                liquidator: decoded.data.liquidator,
            })
        } else if topic0 == &DeficitCreated::SIGNATURE_HASH {
            let decoded = DeficitCreated::decode_log(prim_log).ok()?;
            Some(V3Event::DeficitCreated {
                user: decoded.data.user,
                debt_asset: decoded.data.debtAsset,
                amount_created: decoded.data.amountCreated,
            })
        } else {
            None
        }
    }

    pub fn event_type(&self) -> &'static str {
        match self {
            V3Event::Supply { .. } => "Supply",
            V3Event::Withdraw { .. } => "Withdraw",
            V3Event::Borrow { .. } => "Borrow",
            V3Event::Repay { .. } => "Repay",
            V3Event::LiquidationCall { .. } => "LiquidationCall",
            V3Event::DeficitCreated { .. } => "DeficitCreated",
        }
    }

    /// The owner of the affected position
    pub fn user(&self) -> Address {
        match self {
            V3Event::Supply { on_behalf_of, .. } => *on_behalf_of,
            V3Event::Withdraw { user, .. } => *user,
            V3Event::Borrow { on_behalf_of, .. } => *on_behalf_of,
            V3Event::Repay { user, .. } => *user,
            V3Event::LiquidationCall { user, .. } => *user,
            V3Event::DeficitCreated { user, .. } => *user,
        }
    }

    /// The primary reserve for the audit trail (debt asset for liquidations/deficits)
    pub fn reserve(&self) -> Address {
        match self {
            V3Event::Supply { reserve, .. } => *reserve,
            V3Event::Withdraw { reserve, .. } => *reserve,
            V3Event::Borrow { reserve, .. } => *reserve,
            V3Event::Repay { reserve, .. } => *reserve,
            V3Event::LiquidationCall { debt_asset, .. } => *debt_asset,
            V3Event::DeficitCreated { debt_asset, .. } => *debt_asset,
        }
    }

    /// The liquidation executor (None for non-liquidation events)
    pub fn liquidator(&self) -> Option<Address> {
        match self {
            V3Event::LiquidationCall { liquidator, .. } => Some(*liquidator),
            _ => None,
        }
    }

    /// The primary amount for the audit trail
    pub fn amount(&self) -> U256 {
        match self {
            V3Event::Supply { amount, .. } => *amount,
            V3Event::Withdraw { amount, .. } => *amount,
            V3Event::Borrow { amount, .. } => *amount,
            V3Event::Repay { amount, .. } => *amount,
            V3Event::LiquidationCall { debt_to_cover, .. } => *debt_to_cover,
            V3Event::DeficitCreated { amount_created, .. } => *amount_created,
        }
    }
}
