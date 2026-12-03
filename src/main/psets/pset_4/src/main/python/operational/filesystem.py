"""Durability helpers for native filesystems and Docker Desktop host bind mounts."""
import errno
import logging
import os
import stat

_WARNED = set()


def sync_directory(path, service):
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        # Some Docker Desktop host-directory descriptors support fstat but not fsync.
        is_directory = stat.S_ISDIR(os.fstat(descriptor).st_mode)
        try:
            os.fsync(descriptor)
        except OSError as error:
            if not is_directory or error.errno not in {errno.EBADF, errno.EINVAL, errno.ENOTSUP}:
                raise
            key = (str(path), service)
            if key not in _WARNED:
                logging.getLogger("pset4." + service + ".filesystem").warning(
                    "directory_fsync_unsupported_file_data_fsynced", extra={"error_type": type(error).__name__})
                _WARNED.add(key)
    finally:
        os.close(descriptor)
