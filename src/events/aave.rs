use alloy::sol;

// Aave V3 Pool contract events
// Reference: https://github.com/aave/aave-v3-core/blob/master/contracts/protocol/pool/Pool.sol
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
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub enum AaveEvent {
    Supply {
        reserve: alloy::primitives::Address,
        #[allow(dead_code)]
        user: alloy::primitives::Address,
        on_behalf_of: alloy::primitives::Address,
        amount: alloy::primitives::U256,
    },
    Withdraw {
        reserve: alloy::primitives::Address,
        user: alloy::primitives::Address,
        #[allow(dead_code)]
        to: alloy::primitives::Address,
        amount: alloy::primitives::U256,
    },
    Borrow {
        reserve: alloy::primitives::Address,
        #[allow(dead_code)]
        user: alloy::primitives::Address,
        on_behalf_of: alloy::primitives::Address,
        amount: alloy::primitives::U256,
    },
    Repay {
        reserve: alloy::primitives::Address,
        user: alloy::primitives::Address,
        #[allow(dead_code)]
        repayer: alloy::primitives::Address,
        amount: alloy::primitives::U256,
    },
    LiquidationCall {
        collateral_asset: alloy::primitives::Address,
        debt_asset: alloy::primitives::Address,
        user: alloy::primitives::Address,
        debt_to_cover: alloy::primitives::U256,
        liquidated_collateral_amount: alloy::primitives::U256,
    },
}

impl AaveEvent {
    pub fn event_type(&self) -> &'static str {
        match self {
            AaveEvent::Supply { .. } => "Supply",
            AaveEvent::Withdraw { .. } => "Withdraw",
            AaveEvent::Borrow { .. } => "Borrow",
            AaveEvent::Repay { .. } => "Repay",
            AaveEvent::LiquidationCall { .. } => "LiquidationCall",
        }
    }

    pub fn user(&self) -> alloy::primitives::Address {
        match self {
            AaveEvent::Supply { on_behalf_of, .. } => *on_behalf_of,
            AaveEvent::Withdraw { user, .. } => *user,
            AaveEvent::Borrow { on_behalf_of, .. } => *on_behalf_of,
            AaveEvent::Repay { user, .. } => *user,
            AaveEvent::LiquidationCall { user, .. } => *user,
        }
    }

    pub fn reserve(&self) -> alloy::primitives::Address {
        match self {
            AaveEvent::Supply { reserve, .. } => *reserve,
            AaveEvent::Withdraw { reserve, .. } => *reserve,
            AaveEvent::Borrow { reserve, .. } => *reserve,
            AaveEvent::Repay { reserve, .. } => *reserve,
            AaveEvent::LiquidationCall { debt_asset, .. } => *debt_asset,
        }
    }

    pub fn amount(&self) -> alloy::primitives::U256 {
        match self {
            AaveEvent::Supply { amount, .. } => *amount,
            AaveEvent::Withdraw { amount, .. } => *amount,
            AaveEvent::Borrow { amount, .. } => *amount,
            AaveEvent::Repay { amount, .. } => *amount,
            AaveEvent::LiquidationCall { debt_to_cover, .. } => *debt_to_cover,
        }
    }
}
