"""Shared helpers. Tests that need the pulled data skip when the files are not there."""

import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "_data"
sys.path.insert(0, str(ROOT / "src"))


@pytest.fixture(scope="session")
def data():
    """Path of a file in _data. The test is skipped if the file is not there."""

    def path(name):
        file = DATA_DIR / name
        if not file.exists():
            pytest.skip(f"needs _data/{name}")
        return file

    return path


@pytest.fixture(scope="session")
def filers(data):
    """All institutions of the source file, with the columns that the tests need."""
    columns = ["rssdid", "chartertype", "date", "assets", "liabilities", "equity"]
    columns += ["loans", "cash", "deposits"]
    return pd.read_parquet(data("nyu_call_report.parquet"), columns=columns)


@pytest.fixture(scope="session")
def banks(data):
    """The commercial banks, as the scripts load them."""
    from compare_to_papers import load_sample

    return load_sample(data("nyu_call_report.parquet").parent)


@pytest.fixture(scope="session")
def dataset(data):
    """Load a finished file by the end of its name."""

    def load(name):
        df = pd.read_parquet(data(f"ftsfr_nyu_call_report_{name}.parquet"))
        return df.assign(unique_id=df["unique_id"].astype(str))

    return load
