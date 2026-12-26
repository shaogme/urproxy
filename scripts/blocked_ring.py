"""Run an unmodified local UrProxy *child* with io_uring_setup denied.

This qualification check narrows only the child, never changes host policy and
never requires a privileged capability. Optional test-only libseccomp dependency.
"""
import ctypes
import ctypes.util
import errno
import os
import pathlib
import socket
import subprocess
import sys


def library():
    name = os.getenv("URPROXY_TEST_LIBSECCOMP") or ctypes.util.find_library("seccomp") or "libseccomp.so.2"
    try:
        return ctypes.CDLL(name, use_errno=True)
    except OSError:
        return None


def child(args):
    lib = library()
    if lib is None:
        return 77
    void = ctypes.c_void_p
    ui, i = ctypes.c_uint, ctypes.c_int
    allow, deny = 0x7FFF0000, 0x00050000 | errno.EPERM
    lib.seccomp_init.argtypes, lib.seccomp_init.restype = [ui], void
    lib.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
    lib.seccomp_rule_add.argtypes = [void, ui, i, ui]
    lib.seccomp_load.argtypes = lib.seccomp_release.argtypes = [void]
    ctx = lib.seccomp_init(allow)
    if not ctx:
        raise RuntimeError("cannot allocate test filter")
    try:
        number = lib.seccomp_syscall_resolve_name(b"io_uring_setup")
        if number < 0 or lib.seccomp_rule_add(ctx, deny, number, 0) != 0 or lib.seccomp_load(ctx) != 0:
            raise RuntimeError("cannot narrow this child to deny io_uring_setup")
    finally:
        lib.seccomp_release(ctx)
    os.execv(args[0], args)


def run(binary, fixture, out):
    if library() is None:
        print("seccomp fallback check: SKIP (test-only libseccomp unavailable)")
        return
    sys.dont_write_bytecode=True
    from phase2_integration import Fixture,configure,eventually,get,port
    prefix = [sys.executable,__file__,"child",str(binary)]
    auto = subprocess.run(prefix + ["--print-capabilities"],capture_output=True,text=True,timeout=10)
    (out/"denied-auto.log").write_text(auto.stdout+auto.stderr)
    assert auto.returncode==0 and "actual=Epoll" in auto.stdout and "PermissionDenied" in auto.stdout,auto
    port_fixture=fixture.read_text().replace('mode = "auto"','mode = "uring"')
    with socket.socket() as admin:
        admin.bind(("127.0.0.1",0))
        port_fixture=port_fixture.replace("127.0.0.1:9900",f"127.0.0.1:{admin.getsockname()[1]}")
    blocked=out/"denied.toml"
    blocked.write_text(port_fixture)
    strict=subprocess.run(prefix+["--serve",str(blocked)],capture_output=True,text=True,timeout=10)
    (out/"denied-strict.log").write_text(strict.stdout+strict.stderr)
    assert strict.returncode==1 and "Operation not permitted" in strict.stderr and "actual=Epoll" not in strict.stderr,strict
    (out/"denied-exits.tsv").write_text(f"auto\t{auto.returncode}\nstrict\t{strict.returncode}\n")
    origins=[Fixture(),Fixture()]
    listen,admin=port(),port()
    auto_cfg=out/"denied-serve.toml"
    configure(auto_cfg,"auto","auto",listen,admin,origins)
    log=out/"denied-serve.log"
    try:
        with log.open("wb") as file,subprocess.Popen(prefix+["--serve",str(auto_cfg)],stdout=file,stderr=file) as daemon:
            try:
                eventually(lambda:get(admin,"/ready")[0]==200)
                assert get(listen,"/served-without-ring")==(200,b"x"*13)
                assert log.read_text().count("actual=Epoll")==2 and "downgrade=" in log.read_text()
            finally:
                daemon.terminate()
                if daemon.wait(timeout=5)!=0:
                    raise RuntimeError(log.read_text())
    finally:
        for o in origins:o.stop()
    print("denied io_uring_setup in child only: auto selected Epoll and recorded permission denial; forced uring refused")


if __name__=="__main__":
    if sys.argv[1]=="child":
        raise SystemExit(child(sys.argv[2:]))
    run(pathlib.Path(sys.argv[1]).resolve(),pathlib.Path(sys.argv[2]),pathlib.Path(sys.argv[3]))
