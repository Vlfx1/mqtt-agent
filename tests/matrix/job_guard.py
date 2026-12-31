"""Windows Job Object 封装（KILL_ON_JOB_CLOSE 全树收割）。"""
from __future__ import annotations

import sys
from pathlib import Path
import ctypes
import os



# ── Windows Job Object（路线 A ctypes 原型，2026-11-19 实测三腿全过）──
# 关键时序（实测）：AssignProcessToJobObject **不追溯** assign 之前已存在的
# 子进程 ⇒ supervisor 必须 spawn→assign→写 start，worker 等到 start 才起
# broker。KILL_ON_JOB_CLOSE 在 supervisor 硬杀/句柄关闭时由内核收全树。
_IS_WINDOWS = os.name == "nt"


_JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000


_JOB_OBJECT_BASIC_PROCESS_ID_LIST = 3


_JOB_OBJECT_EXTENDED_LIMIT_INFORMATION = 9


_PROCESS_TERMINATE = 0x0001


_PROCESS_SET_QUOTA = 0x0100



_DWORD = ctypes.c_uint32


_BOOL = ctypes.c_int


_HANDLE = ctypes.c_void_p


_ULONG_PTR = ctypes.c_size_t


_LARGE_INTEGER = ctypes.c_int64


_ULONGLONG = ctypes.c_ulonglong




class _IO_COUNTERS(ctypes.Structure):
    _fields_ = [
        ("ReadOperationCount", _ULONGLONG),
        ("WriteOperationCount", _ULONGLONG),
        ("OtherOperationCount", _ULONGLONG),
        ("ReadTransferCount", _ULONGLONG),
        ("WriteTransferCount", _ULONGLONG),
        ("OtherTransferCount", _ULONGLONG),
    ]




class _JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("PerProcessUserTimeLimit", _LARGE_INTEGER),
        ("PerJobUserTimeLimit", _LARGE_INTEGER),
        ("LimitFlags", _DWORD),
        ("MinimumWorkingSetSize", ctypes.c_size_t),
        ("MaximumWorkingSetSize", ctypes.c_size_t),
        ("ActiveProcessLimit", _DWORD),
        ("Affinity", _ULONG_PTR),
        ("PriorityClass", _DWORD),
        ("SchedulingClass", _DWORD),
    ]




class _JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("BasicLimitInformation", _JOBOBJECT_BASIC_LIMIT_INFORMATION),
        ("IoInfo", _IO_COUNTERS),
        ("ProcessMemoryLimit", ctypes.c_size_t),
        ("JobMemoryLimit", ctypes.c_size_t),
        ("PeakProcessMemoryUsed", ctypes.c_size_t),
        ("PeakJobMemoryUsed", ctypes.c_size_t),
    ]




_kernel32 = None


_kernel32_error: BaseException | None = None




def _load_kernel32():
    """惰性加载 kernel32 原型；失败抛出异常（由 _JobGuard 兜住为 available=False）。"""
    global _kernel32, _kernel32_error
    if _kernel32 is not None:
        return _kernel32
    if _kernel32_error is not None:
        raise _kernel32_error
    if not _IS_WINDOWS:
        exc = OSError("Job Object 仅支持 Windows")
        _kernel32_error = exc
        raise exc
    try:
        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        k32.CreateJobObjectW.argtypes = [ctypes.c_wchar_p, ctypes.c_wchar_p]
        k32.CreateJobObjectW.restype = _HANDLE
        k32.SetInformationJobObject.argtypes = [
            _HANDLE, ctypes.c_int, ctypes.c_void_p, _DWORD]
        k32.SetInformationJobObject.restype = _BOOL
        k32.AssignProcessToJobObject.argtypes = [_HANDLE, _HANDLE]
        k32.AssignProcessToJobObject.restype = _BOOL
        k32.TerminateJobObject.argtypes = [_HANDLE, ctypes.c_uint]
        k32.TerminateJobObject.restype = _BOOL
        k32.OpenProcess.argtypes = [_DWORD, _BOOL, _DWORD]
        k32.OpenProcess.restype = _HANDLE
        k32.CloseHandle.argtypes = [_HANDLE]
        k32.CloseHandle.restype = _BOOL
        k32.QueryInformationJobObject.argtypes = [
            _HANDLE, ctypes.c_int, ctypes.c_void_p, _DWORD,
            ctypes.POINTER(_DWORD)]
        k32.QueryInformationJobObject.restype = _BOOL
    except Exception as exc:  # noqa: BLE001 - 统一降级 available=False
        _kernel32_error = exc
        raise
    _kernel32 = k32
    return k32




class _JobGuard:
    """批11 T2-③ worker+broker 进程树兜底（Windows Job Object）。

    · available : 已成功创建且未 close；非 Windows/API 失败 ⇒ False（安全降级）
    · assign(proc|pid) -> bool：把已存在进程加入 job（Popen 或 PID 均可）
    · terminate() -> bool：TerminateJobObject 收 job 内全树（不关句柄）
    · close() -> None：关句柄；KILL_ON_JOB_CLOSE 触发收割（幂等）
    · list_pids() -> list[int]：job 当前成员（调试/自证用）
    · last_error：最近一次失败原因（诊断用）
    """

    def __init__(self) -> None:
        self._handle: int | None = None
        self._available = False
        self._last_error: BaseException | None = None
        if not _IS_WINDOWS:
            self._last_error = OSError("Job Object 仅支持 Windows")
            return
        try:
            k32 = _load_kernel32()
            handle = k32.CreateJobObjectW(None, None)
            if not handle:
                raise ctypes.WinError(ctypes.get_last_error())
            info = _JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
            info.BasicLimitInformation.LimitFlags = _JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
            ok = k32.SetInformationJobObject(
                handle, _JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
                ctypes.byref(info), ctypes.sizeof(info))
            if not ok:
                err = ctypes.get_last_error()
                k32.CloseHandle(handle)
                raise ctypes.WinError(err)
            self._handle = int(handle)
            self._available = True
        except Exception as exc:  # noqa: BLE001 - 创建失败优雅降级
            self._handle = None
            self._available = False
            self._last_error = exc

    @property
    def available(self) -> bool:
        return self._available

    @property
    def last_error(self) -> BaseException | None:
        return self._last_error

    def assign(self, proc) -> bool:
        """把 Popen 或 PID 加入 job；失败返回 False，不抛异常。"""
        pid = getattr(proc, "pid", proc)
        if not self._available or not self._handle:
            return False
        k32 = _load_kernel32()
        proc_handle = None
        try:
            proc_handle = k32.OpenProcess(
                _PROCESS_SET_QUOTA | _PROCESS_TERMINATE, False, int(pid))
            if not proc_handle:
                self._last_error = ctypes.WinError(ctypes.get_last_error())
                return False
            ok = bool(k32.AssignProcessToJobObject(self._handle, proc_handle))
            if not ok:
                self._last_error = ctypes.WinError(ctypes.get_last_error())
            return ok
        except Exception as exc:  # noqa: BLE001
            self._last_error = exc
            return False
        finally:
            if proc_handle:
                try:
                    k32.CloseHandle(proc_handle)
                except Exception:  # noqa: BLE001
                    pass

    def terminate(self) -> bool:
        if not self._available or not self._handle:
            return False
        try:
            ok = bool(_load_kernel32().TerminateJobObject(self._handle, 1))
            if not ok:
                self._last_error = ctypes.WinError(ctypes.get_last_error())
            return ok
        except Exception as exc:  # noqa: BLE001
            self._last_error = exc
            return False

    def close(self) -> None:
        handle, self._handle = self._handle, None
        self._available = False
        if handle:
            try:
                _load_kernel32().CloseHandle(handle)
            except Exception as exc:  # noqa: BLE001
                self._last_error = exc

    def list_pids(self) -> list[int]:
        """job 当前直接成员 PID（调试用；失败返回空表）。"""
        if not self._available or not self._handle:
            return []
        try:
            k32 = _load_kernel32()
            capacity = 512
            size = 8 + ctypes.sizeof(ctypes.c_size_t) * capacity
            buf = ctypes.create_string_buffer(size)
            returned = _DWORD(0)
            ok = k32.QueryInformationJobObject(
                self._handle, _JOB_OBJECT_BASIC_PROCESS_ID_LIST,
                buf, size, ctypes.byref(returned))
            if not ok:
                return []
            counts = ctypes.cast(buf, ctypes.POINTER(_DWORD))
            count = min(int(counts[1]), capacity)
            arr = ctypes.cast(
                ctypes.addressof(buf) + 8, ctypes.POINTER(ctypes.c_size_t))
            return [int(arr[i]) for i in range(count)]
        except Exception as exc:  # noqa: BLE001
            self._last_error = exc
            return []

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:  # noqa: BLE001
            pass
