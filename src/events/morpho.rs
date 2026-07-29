use alloy::primitives::{Address, B256, U256};
use alloy::sol;
use alloy::sol_types::SolEvent;

// Morpho Blue singleton events. Only the position-relevant subset is tracked:
// lender-side Supply/Withdraw (loan-token deposits) never affect liquidations
// and are deliberately excluded to keep the database small.
// Reference: https://github.com/morpho-org/morpho-blue/blob/main/src/interfaces/IMorpho.sol
// Signature hashes validated against live mainnet logs (block ~25.5M).
sol! {
    #[allow(missing_docs)]
    #[derive(Debug)]

    /// MarketParams struct as emitted by CreateMarket
    struct MarketParams {
        address loanToken;
        address collateralToken;
        address oracle;
        address irm;
        uint256 lltv;
    }

    /// Emitted when a market is created
    event CreateMarket(bytes32 indexed id, MarketParams marketParams);

    /// Emitted on collateral supply
    event SupplyCollateral(
        bytes32 indexed id,
        address indexed caller,
        address indexed onBehalf,
        uint256 assets
    );

    /// Emitted on collateral withdrawal
    event WithdrawCollateral(
        bytes32 indexed id,
        address caller,
        address indexed onBehalf,
        address indexed receiver,
        uint256 assets
    );

    /// Emitted on borrow
    event Borrow(
        bytes32 indexed id,
        address caller,
        address indexed onBehalf,
        address indexed receiver,
        uint256 assets,
        uint256 shares
    );

    /// Emitted on repay
    event Repay(
        bytes32 indexed id,
        address indexed caller,
        address indexed onBehalf,
        uint256 assets,
        uint256 shares
    );

    /// Emitted on liquidation. When the borrower's collateral is fully seized,
    /// the remaining debt is socialized as bad debt (badDebtShares).
    event Liquidate(
        bytes32 indexed id,
        address indexed caller,
        address indexed borrower,
        uint256 repaidAssets,
        uint256 repaidShares,
        uint256 seizedAssets,
        uint256 badDebtAssets,
        uint256 badDebtShares
    );
}

#[derive(Debug, Clone)]
pub enum MorphoEvent {
    CreateMarket {
        id: B256,
        loan_token: Address,
        collateral_token: Address,
        oracle: Address,
        irm: Address,
        lltv: U256,
    },
    SupplyCollateral {
        id: B256,
        on_behalf: Address,
        assets: U256,
    },
    WithdrawCollateral {
        id: B256,
        on_behalf: Address,
        assets: U256,
    },
    Borrow {
        id: B256,
        on_behalf: Address,
        assets: U256,
        shares: U256,
    },
    Repay {
        id: B256,
        on_behalf: Address,
        assets: U256,
        shares: U256,
    },
    Liquidate {
        id: B256,
        borrower: Address,
        caller: Address,
        repaid_assets: U256,
        repaid_shares: U256,
        seized_assets: U256,
        bad_debt_shares: U256,
    },
}

impl MorphoEvent {
    pub fn signatures() -> Vec<B256> {
        vec![
            CreateMarket::SIGNATURE_HASH,
            SupplyCollateral::SIGNATURE_HASH,
            WithdrawCollateral::SIGNATURE_HASH,
            Borrow::SIGNATURE_HASH,
            Repay::SIGNATURE_HASH,
            Liquidate::SIGNATURE_HASH,
        ]
    }

    pub fn decode(log: &alloy::rpc::types::Log) -> Option<Self> {
        let topic0 = log.topic0()?;
        let prim_log = &log.inner;

        if topic0 == &CreateMarket::SIGNATURE_HASH {
            let d = CreateMarket::decode_log(prim_log).ok()?;
            Some(MorphoEvent::CreateMarket {
                id: d.data.id,
                loan_token: d.data.marketParams.loanToken,
                collateral_token: d.data.marketParams.collateralToken,
                oracle: d.data.marketParams.oracle,
                irm: d.data.marketParams.irm,
                lltv: d.data.marketParams.lltv,
            })
        } else if topic0 == &SupplyCollateral::SIGNATURE_HASH {
            let d = SupplyCollateral::decode_log(prim_log).ok()?;
            Some(MorphoEvent::SupplyCollateral {
                id: d.data.id,
                on_behalf: d.data.onBehalf,
                assets: d.data.assets,
            })
        } else if topic0 == &WithdrawCollateral::SIGNATURE_HASH {
            let d = WithdrawCollateral::decode_log(prim_log).ok()?;
            Some(MorphoEvent::WithdrawCollateral {
                id: d.data.id,
                on_behalf: d.data.onBehalf,
                assets: d.data.assets,
            })
        } else if topic0 == &Borrow::SIGNATURE_HASH {
            let d = Borrow::decode_log(prim_log).ok()?;
            Some(MorphoEvent::Borrow {
                id: d.data.id,
                on_behalf: d.data.onBehalf,
                assets: d.data.assets,
                shares: d.data.shares,
            })
        } else if topic0 == &Repay::SIGNATURE_HASH {
            let d = Repay::decode_log(prim_log).ok()?;
            Some(MorphoEvent::Repay {
                id: d.data.id,
                on_behalf: d.data.onBehalf,
                assets: d.data.assets,
                shares: d.data.shares,
            })
        } else if topic0 == &Liquidate::SIGNATURE_HASH {
            let d = Liquidate::decode_log(prim_log).ok()?;
            Some(MorphoEvent::Liquidate {
                id: d.data.id,
                borrower: d.data.borrower,
                caller: d.data.caller,
                repaid_assets: d.data.repaidAssets,
                repaid_shares: d.data.repaidShares,
                seized_assets: d.data.seizedAssets,
                bad_debt_shares: d.data.badDebtShares,
            })
        } else {
            None
        }
    }

    pub fn event_type(&self) -> &'static str {
        match self {
            MorphoEvent::CreateMarket { .. } => "CreateMarket",
            MorphoEvent::SupplyCollateral { .. } => "SupplyCollateral",
            MorphoEvent::WithdrawCollateral { .. } => "WithdrawCollateral",
            MorphoEvent::Borrow { .. } => "Borrow",
            MorphoEvent::Repay { .. } => "Repay",
            MorphoEvent::Liquidate { .. } => "Liquidate",
        }
    }

    pub fn market_id(&self) -> B256 {
        match self {
            MorphoEvent::CreateMarket { id, .. }
            | MorphoEvent::SupplyCollateral { id, .. }
            | MorphoEvent::WithdrawCollateral { id, .. }
            | MorphoEvent::Borrow { id, .. }
            | MorphoEvent::Repay { id, .. }
            | MorphoEvent::Liquidate { id, .. } => *id,
        }
    }

    /// The owner of the affected position (zero for CreateMarket)
    pub fn user(&self) -> Address {
        match self {
            MorphoEvent::CreateMarket { .. } => Address::ZERO,
            MorphoEvent::SupplyCollateral { on_behalf, .. }
            | MorphoEvent::WithdrawCollateral { on_behalf, .. }
            | MorphoEvent::Borrow { on_behalf, .. }
            | MorphoEvent::Repay { on_behalf, .. } => *on_behalf,
            MorphoEvent::Liquidate { borrower, .. } => *borrower,
        }
    }

    /// The liquidation executor (None for non-liquidation events)
    pub fn liquidator(&self) -> Option<Address> {
        match self {
            MorphoEvent::Liquidate { caller, .. } => Some(*caller),
            _ => None,
        }
    }

    /// The primary asset amount for the audit trail
    pub fn amount(&self) -> U256 {
        match self {
            MorphoEvent::CreateMarket { .. } => U256::ZERO,
            MorphoEvent::SupplyCollateral { assets, .. }
            | MorphoEvent::WithdrawCollateral { assets, .. }
            | MorphoEvent::Borrow { assets, .. }
            | MorphoEvent::Repay { assets, .. } => *assets,
            MorphoEvent::Liquidate { repaid_assets, .. } => *repaid_assets,
        }
    }

    /// The borrow-share delta for the audit trail (zero where not applicable)
    pub fn shares(&self) -> U256 {
        match self {
            MorphoEvent::Borrow { shares, .. } | MorphoEvent::Repay { shares, .. } => *shares,
            MorphoEvent::Liquidate {
                repaid_shares,
                bad_debt_shares,
                ..
            } => *repaid_shares + *bad_debt_shares,
            _ => U256::ZERO,
        }
    }
}
