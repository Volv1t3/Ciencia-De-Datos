import pytest

@pytest.fixture(autouse=True)
def private_test_outbox(tmp_path, monkeypatch):
    monkeypatch.setenv('TRANSACTIONS_DIR', str(tmp_path / 'transactions'))
    monkeypatch.setenv('API_LOG_DIR', str(tmp_path / 'logs/api'))
    monkeypatch.setenv('KESTRA_LOG_DIR', str(tmp_path / 'logs/kestra'))
    monkeypatch.delenv('FALLBACK_MODEL_DIR', raising=False)
    monkeypatch.delenv('FALLBACK_EXPORTED_DIR', raising=False)
    monkeypatch.delenv('FORCE_FALLBACK', raising=False)
