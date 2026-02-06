"""
Polymarket Insider Tracker - Configuration
"""

from web3 import Web3

# ── Polygon Network ──────────────────────────────────────────────────────────

HYPERSYNC_URL = "https://polygon.hypersync.xyz"
RPC_URL = "https://polygon-rpc.com"

# ── Polymarket Contracts ─────────────────────────────────────────────────────

CONTRACTS = {
    "ctf_exchange": "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E",
    "neg_risk_ctf_exchange": "0xC5d563A36AE78145C45a50134d48A1215220f80a",
    "neg_risk_adapter": "0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296",
    "conditional_tokens": "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045",
}

# ── Event Signatures ─────────────────────────────────────────────────────────

def _topic0(sig: str) -> str:
    return "0x" + Web3.keccak(text=sig).hex()

EVENTS = {
    "OrderFilled": {
        "signature": "OrderFilled(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)",
        "topic0": _topic0("OrderFilled(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)"),
        "abi_types": ["bytes32", "address", "address", "uint256", "uint256", "uint256", "uint256", "uint256"],
        "field_names": ["order_hash", "maker", "taker", "maker_asset_id", "taker_asset_id", "maker_amount_filled", "taker_amount_filled", "fee"],
        "indexed": ["order_hash"],
    },
    "OrdersMatched": {
        "signature": "OrdersMatched(bytes32,address,uint256,uint256,uint256,uint256)",
        "topic0": _topic0("OrdersMatched(bytes32,address,uint256,uint256,uint256,uint256)"),
        "abi_types": ["bytes32", "address", "uint256", "uint256", "uint256", "uint256"],
        "field_names": ["taker_order_hash", "taker_order_maker", "maker_asset_id", "taker_asset_id", "maker_amount_filled", "taker_amount_filled"],
        "indexed": ["taker_order_hash"],
    },
    "ConditionResolution": {
        "signature": "ConditionResolution(bytes32,address,bytes32,uint256,uint256[])",
        "topic0": _topic0("ConditionResolution(bytes32,address,bytes32,uint256,uint256[])"),
        "abi_types": ["bytes32", "address", "bytes32", "uint256", "uint256[]"],
        "field_names": ["condition_id", "oracle", "question_id", "outcome_slot_count", "payout_numerators"],
        "indexed": ["condition_id"],
    },
    "PayoutRedemption": {
        "signature": "PayoutRedemption(address,bytes32,uint256[],uint256)",
        "topic0": _topic0("PayoutRedemption(address,bytes32,uint256[],uint256)"),
        "abi_types": ["address", "bytes32", "uint256[]", "uint256"],
        "field_names": ["redeemer", "condition_id", "index_sets", "payout"],
        "indexed": ["redeemer", "condition_id"],
    },
    "TransferSingle": {
        "signature": "TransferSingle(address,address,address,uint256,uint256)",
        "topic0": _topic0("TransferSingle(address,address,address,uint256,uint256)"),
        "abi_types": ["address", "address", "address", "uint256", "uint256"],
        "field_names": ["operator", "from_addr", "to_addr", "token_id", "value"],
        "indexed": ["operator", "from_addr", "to_addr"],
    },
}

# ── Polymarket APIs ──────────────────────────────────────────────────────────

CLOB_API_BASE = "https://clob.polymarket.com"
GAMMA_API_BASE = "https://gamma-api.polymarket.com"

# ── Paths ────────────────────────────────────────────────────────────────────

DATA_DIR = "./data"
RAW_DIR = f"{DATA_DIR}/raw_parquet"
DECODED_DIR = f"{DATA_DIR}/decoded"
MARKETS_DIR = f"{DATA_DIR}/markets"
DB_PATH = f"{DATA_DIR}/polymarket.db"

# ── Download Settings ────────────────────────────────────────────────────────

# CTFExchange deploy ~junio 2023, bloque ~44_000_000
START_BLOCK = 44_000_000
END_BLOCK = None
BATCH_SIZE = 100_000

# ── USDC ─────────────────────────────────────────────────────────────────────

USDC_DECIMALS = 6

def to_usdc(raw_amount: int) -> float:
    return raw_amount / (10 ** USDC_DECIMALS)
