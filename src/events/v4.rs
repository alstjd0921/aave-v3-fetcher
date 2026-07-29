use alloy::primitives::{Address, B256, U256};
use alloy::sol;
use alloy::sol_types::SolEvent;

// Aave V4 Spoke contract events. Positions live on Spokes; every
// position-changing action emits from the Spoke address, in SHARES.
// Reference: https://github.com/aave/aave-v4/blob/main/src/spoke/interfaces/ISpoke.sol
sol! {
    #[allow(missing_docs)]
    #[derive(Debug)]

    /// IHubBase.PremiumDelta: change to a user's premium debt
    struct PremiumDelta {
        int256 sharesDelta;
        int256 offsetRayDelta;
        uint256 restoredPremiumRay;
    }

    /// Emitted on the supply action
    event Supply(
        uint256 indexed reserveId,
        address indexed caller,
        address indexed user,
        uint256 suppliedShares,
        uint256 suppliedAmount
    );

    /// Emitted on the withdraw action
    event Withdraw(
        uint256 indexed reserveId,
        address indexed caller,
        address indexed user,
        uint256 withdrawnShares,
        uint256 withdrawnAmount
    );

    /// Emitted on the borrow action
    event Borrow(
        uint256 indexed reserveId,
        address indexed caller,
        address indexed user,
        uint256 drawnShares,
        uint256 drawnAmount
    );

    /// Emitted on the repay action
    event Repay(
        uint256 indexed reserveId,
        address indexed caller,
        address indexed user,
        uint256 drawnShares,
        uint256 totalAmountRepaid,
        PremiumDelta premiumDelta
    );

    /// Emitted when a borrower is liquidated
    event LiquidationCall(
        uint256 indexed collateralReserveId,
        uint256 indexed debtReserveId,
        address indexed user,
        address liquidator,
        bool receiveShares,
        uint256 debtAmountRestored,
        uint256 drawnSharesLiquidated,
        PremiumDelta premiumDelta,
        uint256 collateralAmountRemoved,
        uint256 collateralSharesLiquidated,
        uint256 collateralSharesToLiquidator
    );

    /// Emitted when a reserve deficit (bad debt) is reported to the Hub
    event ReportDeficit(
        uint256 indexed reserveId,
        address indexed user,
        uint256 drawnShares,
        PremiumDelta premiumDelta
    );
}

#[derive(Debug, Clone)]
pub enum V4Event {
    Supply {
        reserve_id: U256,
        user: Address,
        shares: U256,
        amount: U256,
    },
    Withdraw {
        reserve_id: U256,
        user: Address,
        shares: U256,
        amount: U256,
    },
    Borrow {
        reserve_id: U256,
        user: Address,
        shares: U256,
        amount: U256,
    },
    Repay {
        reserve_id: U256,
        user: Address,
        shares: U256,
        amount: U256,
    },
    LiquidationCall {
        collateral_reserve_id: U256,
        debt_reserve_id: U256,
        user: Address,
        liquidator: Address,
        receive_shares: bool,
        debt_amount_restored: U256,
        drawn_shares_liquidated: U256,
        collateral_shares_liquidated: U256,
        collateral_shares_to_liquidator: U256,
    },
    ReportDeficit {
        reserve_id: U256,
        user: Address,
        drawn_shares: U256,
    },
}

impl V4Event {
    pub fn signatures() -> Vec<B256> {
        vec![
            Supply::SIGNATURE_HASH,
            Withdraw::SIGNATURE_HASH,
            Borrow::SIGNATURE_HASH,
            Repay::SIGNATURE_HASH,
            LiquidationCall::SIGNATURE_HASH,
            ReportDeficit::SIGNATURE_HASH,
        ]
    }

    pub fn decode(log: &alloy::rpc::types::Log) -> Option<Self> {
        let topic0 = log.topic0()?;
        let prim_log = &log.inner;

        if topic0 == &Supply::SIGNATURE_HASH {
            let decoded = Supply::decode_log(prim_log).ok()?;
            Some(V4Event::Supply {
                reserve_id: decoded.data.reserveId,
                user: decoded.data.user,
                shares: decoded.data.suppliedShares,
                amount: decoded.data.suppliedAmount,
            })
        } else if topic0 == &Withdraw::SIGNATURE_HASH {
            let decoded = Withdraw::decode_log(prim_log).ok()?;
            Some(V4Event::Withdraw {
                reserve_id: decoded.data.reserveId,
                user: decoded.data.user,
                shares: decoded.data.withdrawnShares,
                amount: decoded.data.withdrawnAmount,
            })
        } else if topic0 == &Borrow::SIGNATURE_HASH {
            let decoded = Borrow::decode_log(prim_log).ok()?;
            Some(V4Event::Borrow {
                reserve_id: decoded.data.reserveId,
                user: decoded.data.user,
                shares: decoded.data.drawnShares,
                amount: decoded.data.drawnAmount,
            })
        } else if topic0 == &Repay::SIGNATURE_HASH {
            let decoded = Repay::decode_log(prim_log).ok()?;
            Some(V4Event::Repay {
                reserve_id: decoded.data.reserveId,
                user: decoded.data.user,
                shares: decoded.data.drawnShares,
                amount: decoded.data.totalAmountRepaid,
            })
        } else if topic0 == &LiquidationCall::SIGNATURE_HASH {
            let decoded = LiquidationCall::decode_log(prim_log).ok()?;
            Some(V4Event::LiquidationCall {
                collateral_reserve_id: decoded.data.collateralReserveId,
                debt_reserve_id: decoded.data.debtReserveId,
                user: decoded.data.user,
                liquidator: decoded.data.liquidator,
                receive_shares: decoded.data.receiveShares,
                debt_amount_restored: decoded.data.debtAmountRestored,
                drawn_shares_liquidated: decoded.data.drawnSharesLiquidated,
                collateral_shares_liquidated: decoded.data.collateralSharesLiquidated,
                collateral_shares_to_liquidator: decoded.data.collateralSharesToLiquidator,
            })
        } else if topic0 == &ReportDeficit::SIGNATURE_HASH {
            let decoded = ReportDeficit::decode_log(prim_log).ok()?;
            Some(V4Event::ReportDeficit {
                reserve_id: decoded.data.reserveId,
                user: decoded.data.user,
                drawn_shares: decoded.data.drawnShares,
            })
        } else {
            None
        }
    }

    pub fn event_type(&self) -> &'static str {
        match self {
            V4Event::Supply { .. } => "Supply",
            V4Event::Withdraw { .. } => "Withdraw",
            V4Event::Borrow { .. } => "Borrow",
            V4Event::Repay { .. } => "Repay",
            V4Event::LiquidationCall { .. } => "LiquidationCall",
            V4Event::ReportDeficit { .. } => "ReportDeficit",
        }
    }

    /// The owner of the affected position
    pub fn user(&self) -> Address {
        match self {
            V4Event::Supply { user, .. }
            | V4Event::Withdraw { user, .. }
            | V4Event::Borrow { user, .. }
            | V4Event::Repay { user, .. }
            | V4Event::LiquidationCall { user, .. }
            | V4Event::ReportDeficit { user, .. } => *user,
        }
    }

    /// The primary reserve for the audit trail (debt reserve for liquidations)
    pub fn reserve_id(&self) -> U256 {
        match self {
            V4Event::Supply { reserve_id, .. }
            | V4Event::Withdraw { reserve_id, .. }
            | V4Event::Borrow { reserve_id, .. }
            | V4Event::Repay { reserve_id, .. }
            | V4Event::ReportDeficit { reserve_id, .. } => *reserve_id,
            V4Event::LiquidationCall {
                debt_reserve_id, ..
            } => *debt_reserve_id,
        }
    }

    /// The liquidation executor (None for non-liquidation events)
    pub fn liquidator(&self) -> Option<Address> {
        match self {
            V4Event::LiquidationCall { liquidator, .. } => Some(*liquidator),
            _ => None,
        }
    }

    /// The primary share delta for the audit trail
    pub fn shares(&self) -> U256 {
        match self {
            V4Event::Supply { shares, .. }
            | V4Event::Withdraw { shares, .. }
            | V4Event::Borrow { shares, .. }
            | V4Event::Repay { shares, .. } => *shares,
            V4Event::LiquidationCall {
                drawn_shares_liquidated,
                ..
            } => *drawn_shares_liquidated,
            V4Event::ReportDeficit { drawn_shares, .. } => *drawn_shares,
        }
    }

    /// The primary underlying-asset amount for the audit trail
    pub fn amount(&self) -> U256 {
        match self {
            V4Event::Supply { amount, .. }
            | V4Event::Withdraw { amount, .. }
            | V4Event::Borrow { amount, .. }
            | V4Event::Repay { amount, .. } => *amount,
            V4Event::LiquidationCall {
                debt_amount_restored,
                ..
            } => *debt_amount_restored,
            V4Event::ReportDeficit { .. } => U256::ZERO,
        }
    }
}
