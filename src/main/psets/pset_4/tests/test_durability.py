import errno
import os
import pytest
from operational.filesystem import sync_directory
from api.audit.transaction_log import TransactionLog
from test_audit import event

def test_unsupported_directory_sync_is_explicit_but_not_data_loss(tmp_path, monkeypatch):
    original=os.fsync
    def fsync(descriptor):
        import stat
        if stat.S_ISDIR(os.fstat(descriptor).st_mode):
            raise OSError(errno.EBADF,'unsupported directory flush')
        return original(descriptor)
    monkeypatch.setattr(os,'fsync',fsync)
    TransactionLog(tmp_path).append(event({'a':1.}))
    assert len(list((tmp_path/'pending').glob('*.jsonl')))==1

def test_file_fsync_errors_still_refuse_acknowledgement(tmp_path,monkeypatch):
    def fsync(descriptor):raise OSError(errno.EIO,'disk failure')
    monkeypatch.setattr(os,'fsync',fsync)
    with pytest.raises(OSError):TransactionLog(tmp_path).append(event({'a':1.}))
    assert not list((tmp_path/'pending').glob('*.jsonl'))

def test_real_directory_io_errors_are_not_ignored(tmp_path,monkeypatch):
    def fsync(descriptor):raise OSError(errno.EIO,'disk failure')
    monkeypatch.setattr(os,'fsync',fsync)
    with pytest.raises(OSError):sync_directory(tmp_path,'api')
