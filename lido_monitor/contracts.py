"""Official Ethereum Mainnet Lido contract addresses and RPC defaults.

Addresses verified against https://docs.lido.fi/deployed-contracts/
and live Ethereum Mainnet RPC calls.
"""

from __future__ import annotations

CHAIN_ID = 1
CHAIN_NAME = "ethereum-mainnet"

DEFAULT_RPC_A = {
    "id": "publicnode",
    "name": "PublicNode",
    "url": "https://ethereum-rpc.publicnode.com",
}

DEFAULT_RPC_B = {
    "id": "drpc",
    "name": "dRPC",
    "url": "https://eth.drpc.org",
}

CONTRACTS = {
    "steth": {
        "label": "Lido / stETH (proxy)",
        "address": "0xae7ab96520DE3A18E5e111B5EaAb095312D7fE84",
        "source": "https://docs.lido.fi/deployed-contracts/",
    },
    "withdrawal_queue": {
        "label": "WithdrawalQueueERC721 (proxy)",
        "address": "0x889edC2eDab5f40e902b864aD4d7AdE8E412F9B1",
        "source": "https://docs.lido.fi/deployed-contracts/",
    },
    "withdrawal_vault": {
        "label": "WithdrawalVault (proxy)",
        "address": "0xB9D7934878B5FB9610B3fE8A5e441e8fad7E293f",
        "source": "https://docs.lido.fi/deployed-contracts/",
    },
    "el_rewards_vault": {
        "label": "ELRewardsVault",
        "address": "0x388C818CA8B9251b393131C08a736A67ccB19297",
        "source": "https://docs.lido.fi/deployed-contracts/",
    },
    "csm_0x01": {
        "label": "CSM 0x01 CSModule (proxy)",
        "address": "0xdA7dE2ECdDfccC6c3AF10108Db212ACBBf9EA83F",
        "source": "https://docs.lido.fi/deployed-contracts/",
    },
    "csm_0x02": {
        "label": "CSM 0x02 CSModule (proxy)",
        "address": "0x792Cd25e4aE3578375031FB55e048E163A804F7B",
        "source": "https://docs.lido.fi/deployed-contracts/",
    },
}
