"""Allowlisted provider-owned command builders."""

from __future__ import annotations

from collections.abc import Sequence
import re


class CommandPolicyError(ValueError):
    pass


CONTAINER_IMPORT_DIAGNOSTIC = (
    "import os,sys,importlib.util;"
    "print('CWD='+os.getcwd());"
    "print('EXECUTABLE='+sys.executable);"
    "print('SYS_PATH='+repr(sys.path));"
    "print('FIND_SPEC_APP='+repr(importlib.util.find_spec('app')))"
)

CONTAINER_ENVIRONMENT_DIAGNOSTIC = (
    "import os,sys,importlib.util;"
    "print('CWD='+os.getcwd());"
    "print('FIND_SPEC_APP='+repr(importlib.util.find_spec('app')));"
    "[print('ENV_'+name+'='+repr(os.environ.get(name))) for name in "
    "('RANK','LOCAL_RANK','WORLD_SIZE','MASTER_ADDR','MASTER_PORT')]"
)

CONTAINER_OUTPUT_BIND_DIAGNOSTIC = (
    "import os,sys,importlib.util;"
    "from pathlib import Path;"
    "probe=Path('/outputs/cora_write_probe.txt');"
    "probe.write_text('CORA-R7-WRITE-PROBE\\n',encoding='utf-8');"
    "print('CWD='+os.getcwd());"
    "print('FIND_SPEC_APP='+repr(importlib.util.find_spec('app')));"
    "print('OUTPUT_EXISTS='+str(Path('/outputs').is_dir()));"
    "print('OUTPUT_WRITABLE='+str(os.access('/outputs',os.W_OK)));"
    "print('PROBE='+probe.read_text(encoding='utf-8').strip())"
)


_READ_ONLY_EXACT = {
    ("hostname",),
    ("id",),
    ("pwd",),
    ("id", "-un"),
    ("sinfo",),
    ("sinfo", "--version"),
    ("scontrol", "--version"),
    ("sbatch", "--version"),
    ("srun", "--version"),
    ("singularity", "--version"),
    ("apptainer", "--version"),
    ("quota", "-s"),
}


def _safe_absolute_path(path: str) -> str:
    if (
        not path.startswith("/")
        or any(char in path for char in (";", "|", "&", "`", "\n", "\r", " "))
        or ".." in path.split("/")
    ):
        raise CommandPolicyError("unsafe absolute path")
    return path


def build_read_only_probe_commands() -> tuple[tuple[str, ...], ...]:
    return (
        ("hostname",),
        ("id",),
        ("id", "-un"),
        ("pwd",),
        ("sinfo", "--version"),
        ("sinfo",),
        ("scontrol", "show", "config"),
        ("scontrol", "show", "partition"),
        ("sbatch", "--version"),
        ("srun", "--version"),
        ("singularity", "--version"),
        ("apptainer", "--version"),
        ("df", "-P", "-h"),
    )


def build_association_command(username: str) -> tuple[str, ...]:
    if re.fullmatch(r"[A-Za-z0-9_.-]+", username) is None:
        raise CommandPolicyError("unsafe remote username")
    return validate_read_only_command(
        (
            "sacctmgr",
            "-nP",
            "show",
            "assoc",
            "where",
            f"user={username}",
            "format=User,Account,Partition,DefaultQOS,QOS",
        )
    )


def build_home_metadata_commands(home: str) -> tuple[tuple[str, ...], ...]:
    if not home.startswith("/") or any(char in home for char in (";", "|", "&", "`", "\n", "\r")):
        raise CommandPolicyError("unsafe home path")
    return (
        *build_path_access_commands(home),
        validate_read_only_command(("df", "-P", "-h", home)),
        validate_read_only_command(("stat", "-c", "%F", home)),
        validate_read_only_command(("stat", "-c", "%a", home)),
        validate_read_only_command(("stat", "-c", "%U:%G", home)),
    )


def build_path_access_commands(path: str) -> tuple[tuple[str, ...], ...]:
    if not path.startswith("/") or any(char in path for char in (";", "|", "&", "`", "\n", "\r")):
        raise CommandPolicyError("unsafe path")
    return tuple(
        validate_read_only_command(("test", flag, path))
        for flag in ("-d", "-r", "-w", "-x")
    )


def build_runtime_version_command(binary: str) -> tuple[str, ...]:
    if not binary.startswith("/") or not binary.endswith("/singularity"):
        raise CommandPolicyError("runtime binary must be an absolute singularity path")
    if any(char in binary for char in (";", "|", "&", "`", "\n", "\r", " ")):
        raise CommandPolicyError("unsafe runtime binary")
    return validate_read_only_command((binary, "--version"))


def build_runtime_build_help_command(binary: str) -> tuple[str, ...]:
    _safe_absolute_path(binary)
    if not binary.endswith("/singularity"):
        raise CommandPolicyError("runtime binary must be an absolute singularity path")
    return validate_read_only_command((binary, "build", "--help"))


def build_runtime_exec_help_command(binary: str) -> tuple[str, ...]:
    _safe_absolute_path(binary)
    if not binary.endswith("/singularity"):
        raise CommandPolicyError("runtime binary must be an absolute singularity path")
    return validate_read_only_command((binary, "exec", "--help"))


def build_runtime_inspect_command(binary: str, image: str) -> tuple[str, ...]:
    _safe_absolute_path(binary)
    _safe_absolute_path(image)
    if not binary.endswith("/singularity"):
        raise CommandPolicyError("runtime binary must be an absolute singularity path")
    return validate_read_only_command((binary, "inspect", image))


def build_runtime_inspect_option_command(binary: str, image: str, option: str) -> tuple[str, ...]:
    _safe_absolute_path(binary)
    _safe_absolute_path(image)
    if not binary.endswith("/singularity") or option not in {"--json", "--environment", "--runscript"}:
        raise CommandPolicyError("unsupported singularity inspect option")
    return validate_read_only_command((binary, "inspect", option, image))


def build_sif_list_command(binary: str, image: str) -> tuple[str, ...]:
    _safe_absolute_path(binary)
    _safe_absolute_path(image)
    if not binary.endswith("/singularity"):
        raise CommandPolicyError("runtime binary must be an absolute singularity path")
    return validate_read_only_command((binary, "sif", "list", image))


def build_container_import_diagnostic_command(
    binary: str,
    image: str,
    working_directory: str | None = None,
) -> tuple[str, ...]:
    _safe_absolute_path(binary)
    _safe_absolute_path(image)
    if not binary.endswith("/singularity"):
        raise CommandPolicyError("runtime binary must be an absolute singularity path")
    command: tuple[str, ...] = (binary, "exec", "--containall")
    if working_directory is not None:
        command += ("--pwd", _safe_absolute_path(working_directory))
    return validate_read_only_command(command + (image, "python3", "-c", CONTAINER_IMPORT_DIAGNOSTIC))


def build_container_environment_diagnostic_command(
    binary: str,
    image: str,
    working_directory: str,
    environment: dict[str, str],
) -> tuple[str, ...]:
    """Build a fixed, non-training environment probe for one SIF."""

    _safe_absolute_path(binary)
    _safe_absolute_path(image)
    _safe_absolute_path(working_directory)
    if not binary.endswith("/singularity") or not environment:
        raise CommandPolicyError("invalid environment diagnostic inputs")
    if any(
        not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name)
        or not re.fullmatch(r"[A-Za-z0-9_.:/-]+", value)
        for name, value in environment.items()
    ):
        raise CommandPolicyError("unsafe environment diagnostic value")
    env_spec = ",".join(f"{name}={environment[name]}" for name in sorted(environment))
    return validate_read_only_command((
        binary, "exec", "--containall", "--pwd", working_directory,
        "--env", env_spec, image, "python3", "-c", CONTAINER_ENVIRONMENT_DIAGNOSTIC,
    ))


def build_container_output_bind_diagnostic_command(
    binary: str,
    image: str,
    working_directory: str,
    host_output: str,
    environment: dict[str, str],
) -> tuple[str, ...]:
    """Build the fixed disposable writable-bind probe; never runs training."""

    _safe_absolute_path(binary)
    _safe_absolute_path(image)
    _safe_absolute_path(working_directory)
    _safe_absolute_path(host_output)
    if not binary.endswith("/singularity") or not environment:
        raise CommandPolicyError("invalid writable output diagnostic inputs")
    if any(
        not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name)
        or not re.fullmatch(r"[A-Za-z0-9_.:/-]+", value)
        for name, value in environment.items()
    ):
        raise CommandPolicyError("unsafe writable output diagnostic environment")
    env_spec = ",".join(f"{name}={environment[name]}" for name in sorted(environment))
    return validate_mutating_command((
        binary,
        "exec",
        "--containall",
        "--pwd",
        working_directory,
        "--bind",
        f"{host_output}:/outputs:rw",
        "--env",
        env_spec,
        image,
        "python3",
        "-c",
        CONTAINER_OUTPUT_BIND_DIAGNOSTIC,
    ))


def _r8_preflight_code(probe_filename: str) -> str:
    return (
        "import os,importlib.util;from pathlib import Path;"
        f"probe=Path('/outputs/{probe_filename}');"
        f"probe.write_text('CORA-R8-PREFLIGHT:{probe_filename}\\n',encoding='utf-8');"
        "print('CWD='+os.getcwd());"
        "print('FIND_SPEC_APP='+repr(importlib.util.find_spec('app')));"
        "print('OUTPUT_EXISTS='+str(Path('/outputs').is_dir()));"
        "print('OUTPUT_WRITABLE='+str(os.access('/outputs',os.W_OK)));"
        "[print('ENV_'+name+'='+repr(os.environ.get(name))) for name in "
        "('RANK','LOCAL_RANK','WORLD_SIZE','MASTER_ADDR','MASTER_PORT')]"
    )


def _validate_r8_probe_filename(probe_filename: str) -> str:
    if re.fullmatch(r"\.cora_r8_preflight_[0-9]{8}T[0-9]{6}Z", probe_filename) is None:
        raise CommandPolicyError("unsafe R8 preflight filename")
    return probe_filename


def build_container_output_preflight_command(
    binary: str,
    image: str,
    working_directory: str,
    host_output: str,
    probe_filename: str,
    environment: dict[str, str],
) -> tuple[str, ...]:
    """Build a uniquely named, non-training production-output bind probe."""

    _safe_absolute_path(binary)
    _safe_absolute_path(image)
    _safe_absolute_path(working_directory)
    _safe_absolute_path(host_output)
    probe_filename = _validate_r8_probe_filename(probe_filename)
    if not binary.endswith("/singularity") or not environment:
        raise CommandPolicyError("invalid R8 output preflight inputs")
    if any(
        not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name)
        or not re.fullmatch(r"[A-Za-z0-9_.:/-]+", value)
        for name, value in environment.items()
    ):
        raise CommandPolicyError("unsafe R8 output preflight environment")
    env_spec = ",".join(f"{name}={environment[name]}" for name in sorted(environment))
    return validate_mutating_command((
        binary,
        "exec",
        "--containall",
        "--pwd",
        working_directory,
        "--bind",
        f"{host_output}:/outputs:rw",
        "--env",
        env_spec,
        image,
        "python3",
        "-c",
        _r8_preflight_code(probe_filename),
    ))


def build_sha256_command(path: str) -> tuple[str, ...]:
    return validate_read_only_command(("sha256sum", _safe_absolute_path(path)))


def build_remote_stat_command(path: str) -> tuple[str, ...]:
    """Return bounded file metadata used by staging verification."""

    return validate_read_only_command((
        "stat", "-c", "%F|%a|%U:%G|%s", _safe_absolute_path(path)
    ))


def build_filesystem_device_command(path: str) -> tuple[str, ...]:
    """Return the device ID used to prove same-filesystem hard-linking."""

    return validate_read_only_command(("stat", "-c", "%d", _safe_absolute_path(path)))


def build_filesystem_type_command(path: str) -> tuple[str, ...]:
    return validate_read_only_command(("stat", "-f", "-c", "%T", _safe_absolute_path(path)))


def build_acl_command(path: str) -> tuple[str, ...]:
    """Read one path's POSIX ACL without exposing file contents."""

    return validate_read_only_command(("getfacl", "-cp", _safe_absolute_path(path)))


def build_realpath_command(path: str) -> tuple[str, ...]:
    """Resolve one existing path without executing a shell."""

    return validate_read_only_command(("realpath", "-e", "--", _safe_absolute_path(path)))


def build_quota_command() -> tuple[str, ...]:
    return validate_read_only_command(("quota", "-s"))


def build_directory_inventory_command(path: str) -> tuple[str, ...]:
    """List only regular files immediately under one approved directory."""

    return validate_read_only_command((
        "find", _safe_absolute_path(path), "-maxdepth", "1", "-type", "f", "-printf", "%f\\n"
    ))


def build_empty_directory_inventory_command(path: str) -> tuple[str, ...]:
    """List every immediate directory entry for an emptiness preflight."""

    return validate_read_only_command((
        "find", _safe_absolute_path(path), "-mindepth", "1", "-maxdepth", "1", "-print"
    ))


def build_archive_member_list_command(path: str) -> tuple[str, ...]:
    """List an already-uploaded archive without extracting it."""

    return validate_read_only_command(("tar", "-tf", _safe_absolute_path(path)))


def build_archive_extract_command(archive: str, destination: str) -> tuple[str, ...]:
    """Extract one provider-approved archive into one provider-owned directory."""

    return validate_mutating_command((
        "tar", "-xf", _safe_absolute_path(archive), "-C", _safe_absolute_path(destination),
        "--no-same-owner", "--no-same-permissions", "--",
    ))


def build_remove_model_staging_directory(path: str) -> tuple[str, ...]:
    safe = _safe_absolute_path(path)
    if re.search(r"/\.cora-model-stage-[A-Za-z0-9][A-Za-z0-9_.:-]*$", safe) is None:
        raise CommandPolicyError("cleanup path is not a provider-owned model staging directory")
    return validate_mutating_command(("rm", "-rf", safe))


def build_remove_output_preflight_command(path: str) -> tuple[str, ...]:
    safe = _safe_absolute_path(path)
    if re.fullmatch(r"/gpfs/scratch/.*/\.cora_r8_preflight_[0-9]{8}T[0-9]{6}Z", safe) is None:
        raise CommandPolicyError("cleanup path is not a uniquely named R8 preflight file")
    return validate_mutating_command(("rm", "-f", safe))


def build_squeue_command(job_id: str) -> tuple[str, ...]:
    if re.fullmatch(r"[0-9]+(?:_[0-9]+)?", job_id) is None:
        raise CommandPolicyError("unsafe Slurm job ID")
    return validate_read_only_command(("squeue", "-h", "-j", job_id, "-o", "%T|%R|%N|%M"))


def build_sacct_command(job_id: str) -> tuple[str, ...]:
    if re.fullmatch(r"[0-9]+(?:_[0-9]+)?", job_id) is None:
        raise CommandPolicyError("unsafe Slurm job ID")
    return validate_read_only_command((
        "sacct", "-nP", "-j", job_id,
        "--format=JobID,JobName,State,ExitCode,Elapsed,AllocCPUS,ReqCPUS,ReqMem,MaxRSS,NNodes,NTasks,NodeList,Submit,Start,End",
    ))


def build_historical_sacct_command(job_id: str) -> tuple[str, ...]:
    """Query immutable job-level accounting fields for completed jobs.

    ``scontrol show job`` is not a reliable historical source after Slurm
    purges a completed job.  Keep this query separate from the legacy
    observation query so existing status consumers retain their contract.
    """

    if re.fullmatch(r"[0-9]+(?:_[0-9]+)?", job_id) is None:
        raise CommandPolicyError("unsafe Slurm job ID")
    return validate_read_only_command((
        "sacct", "-X", "-nP", "-j", job_id,
        "--format=JobID,JobName,User,Account,Partition,QOS,State,ExitCode,Submit,Start,End,ReqCPUS,AllocCPUS,NNodes,NTasks,ReqMem,NodeList,ReqTRES,AllocTRES",
    ))


def build_sacct_application_steps_command(job_id: str) -> tuple[str, ...]:
    """Query application steps and CPU allocation without batch/extern rows."""

    if re.fullmatch(r"[0-9]+(?:_[0-9]+)?", job_id) is None:
        raise CommandPolicyError("unsafe Slurm job ID")
    return validate_read_only_command((
        "sacct", "-nP", "-j", job_id,
        "--format=JobID,JobName,State,ExitCode,NTasks,NNodes,AllocCPUS,NodeList",
    ))


def build_scontrol_job_command(job_id: str) -> tuple[str, ...]:
    if re.fullmatch(r"[0-9]+(?:_[0-9]+)?", job_id) is None:
        raise CommandPolicyError("unsafe Slurm job ID")
    return validate_read_only_command(("scontrol", "show", "job", job_id))


def build_cat_command(path: str) -> tuple[str, ...]:
    return validate_read_only_command(("cat", _safe_absolute_path(path)))


def build_mkdir_command(paths: Sequence[str]) -> tuple[str, ...]:
    values = tuple(_safe_absolute_path(path) for path in paths)
    if not values:
        raise CommandPolicyError("mkdir requires at least one path")
    return ("mkdir", "-p", *values)


def build_restricted_mkdir_command(path: str) -> tuple[str, ...]:
    """Create only the provider-owned staging directory with mode 700."""

    return validate_mutating_command(("mkdir", "-p", "-m", "700", _safe_absolute_path(path)))


def build_exclusive_private_mkdir_command(path: str) -> tuple[str, ...]:
    """Create one private directory and fail if the final path already exists."""

    return validate_mutating_command(("mkdir", "-m", "700", _safe_absolute_path(path)))


def build_private_chmod_command(path: str) -> tuple[str, ...]:
    return validate_mutating_command(("chmod", "600", _safe_absolute_path(path)))


def build_private_directory_chmod_command(path: str) -> tuple[str, ...]:
    """Normalize one approved directory to exactly mode 0700."""

    return validate_mutating_command(("chmod", "00700", _safe_absolute_path(path)))


def build_exclusive_link_command(source: str, destination: str) -> tuple[str, ...]:
    """Publish one same-filesystem hard link without replacing ``destination``."""

    return validate_mutating_command((
        "ln", "-T", _safe_absolute_path(source), _safe_absolute_path(destination)
    ))


def build_remove_staging_temp_command(path: str) -> tuple[str, ...]:
    """Remove only a uniquely named CORA staging temporary path."""

    safe = _safe_absolute_path(path)
    if re.search(r"\.cora-stage-[A-Za-z0-9][A-Za-z0-9_.-]*\.tmp$", safe) is None:
        raise CommandPolicyError("cleanup path is not a CORA staging temporary")
    return validate_mutating_command(("rm", "-f", safe))


def build_remove_diagnostic_command(path: str) -> tuple[str, ...]:
    """Remove only a provider-owned disposable R7 diagnostic directory."""

    safe = _safe_absolute_path(path)
    if not safe.startswith("/tmp/cora-r7-output-bind-probe-"):
        raise CommandPolicyError("diagnostic cleanup path is not provider-owned")
    return validate_mutating_command(("rm", "-rf", safe))


def build_singularity_build_command(
    binary: str,
    destination: str,
    source: str,
    *,
    source_scheme: str,
) -> tuple[str, ...]:
    _safe_absolute_path(binary)
    if not binary.endswith("/singularity"):
        raise CommandPolicyError("runtime binary must be an absolute singularity path")
    destination = _safe_absolute_path(destination)
    source = _safe_absolute_path(source)
    if source_scheme != "oci-archive":
        raise CommandPolicyError("only the validated oci-archive conversion scheme is supported")
    return validate_mutating_command((binary, "build", destination, f"oci-archive://{source}"))


def build_sbatch_submit_command(script: str) -> tuple[str, ...]:
    return validate_mutating_command(("sbatch", _safe_absolute_path(script)))


def build_sbatch_submit_stdin_command() -> tuple[str, ...]:
    """Build the provider-owned real-submit command for an exact stdin script."""

    return validate_mutating_command(("sbatch",))


def validate_read_only_command(argv: Sequence[str], *, allow_test_only: bool = False) -> tuple[str, ...]:
    values = tuple(str(item) for item in argv)
    if len(values) == 3 and values[0].startswith("/") and values[0].endswith("/singularity") and values[1:] == ("exec", "--help"):
        _safe_absolute_path(values[0])
        return values
    if len(values) == 4 and values[0].startswith("/") and values[0].endswith("/singularity") and values[1:3] == ("sif", "list"):
        _safe_absolute_path(values[0])
        _safe_absolute_path(values[3])
        return values
    if len(values) == 4 and values[0].startswith("/") and values[0].endswith("/singularity") and values[1] == "inspect" and values[2] in {"--json", "--environment", "--runscript"}:
        _safe_absolute_path(values[0])
        _safe_absolute_path(values[3])
        return values
    if (
        len(values) in {7, 9}
        and values[0].startswith("/")
        and values[0].endswith("/singularity")
        and values[1:3] == ("exec", "--containall")
        and values[-3:] == ("python3", "-c", CONTAINER_IMPORT_DIAGNOSTIC)
    ):
        _safe_absolute_path(values[0])
        if len(values) == 7:
            _safe_absolute_path(values[3])
        else:
            if values[3] != "--pwd":
                raise CommandPolicyError("unsupported container diagnostic shape")
            _safe_absolute_path(values[4])
            _safe_absolute_path(values[5])
        return values
    if (
        len(values) >= 10
        and values[0].startswith("/")
        and values[0].endswith("/singularity")
        and values[1:3] == ("exec", "--containall")
        and values[-3:] == ("python3", "-c", CONTAINER_ENVIRONMENT_DIAGNOSTIC)
    ):
        _safe_absolute_path(values[0])
        option_values = values[3:-4]
        if len(option_values) != 4 or option_values[0] != "--pwd" or option_values[2] != "--env":
            raise CommandPolicyError("unsupported container environment diagnostic shape")
        _safe_absolute_path(option_values[1])
        _safe_absolute_path(values[-4])
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*=[A-Za-z0-9_.:/-]+(?:,[A-Za-z_][A-Za-z0-9_]*=[A-Za-z0-9_.:/-]+)*", values[-5]):
            raise CommandPolicyError("unsafe container environment diagnostic mapping")
        return values
    if not values or any(any(char in item for char in (";", "&", "`", "\n", "\r")) for item in values):
        raise CommandPolicyError("empty or shell-metacharacter command rejected")
    if values in _READ_ONLY_EXACT:
        return values
    if len(values) == 2 and values[1] == "--version" and values[0].startswith("/") and values[0].endswith("/singularity"):
        if any(char in values[0] for char in (";", "|", "&", "`", "\n", "\r", " ")):
            raise CommandPolicyError("unsafe runtime binary")
        return values
    if len(values) == 3 and values[0].startswith("/") and values[0].endswith("/singularity") and values[1:] == ("build", "--help"):
        _safe_absolute_path(values[0])
        return values
    if len(values) == 3 and values[0].startswith("/") and values[0].endswith("/singularity") and values[1] == "inspect":
        _safe_absolute_path(values[0])
        _safe_absolute_path(values[2])
        return values
    if values[:2] == ("getfacl", "-cp") and len(values) == 3:
        return (values[0], values[1], _safe_absolute_path(values[2]))
    if values[:3] == ("realpath", "-e", "--") and len(values) == 4:
        return (values[0], values[1], values[2], _safe_absolute_path(values[3]))
    if values[:3] == ("scontrol", "show", "job") and len(values) == 4 and re.fullmatch(r"[0-9]+(?:_[0-9]+)?", values[3]):
        return values
    if values[:1] == ("sha256sum",) and len(values) == 2:
        return (values[0], _safe_absolute_path(values[1]))
    if values[:2] == ("tar", "-tf") and len(values) == 3:
        return (values[0], values[1], _safe_absolute_path(values[2]))
    if values[:1] == ("cat",) and len(values) == 2:
        return (values[0], _safe_absolute_path(values[1]))
    if (
        len(values) == 8
        and values[0] == "find"
        and values[2:] == ("-maxdepth", "1", "-type", "f", "-printf", "%f\\n")
    ):
        return (values[0], _safe_absolute_path(values[1]), *values[2:])
    if (
        len(values) == 7
        and values[0] == "find"
        and values[2:] == ("-mindepth", "1", "-maxdepth", "1", "-print")
    ):
        return (values[0], _safe_absolute_path(values[1]), *values[2:])
    if values[:2] == ("squeue", "-h") and len(values) == 6 and values[2] == "-j" and values[4] == "-o":
        if re.fullmatch(r"[0-9]+(?:_[0-9]+)?", values[3]) is None or values[5] != "%T|%R|%N|%M":
            raise CommandPolicyError("unsupported squeue query")
        return values
    if values[:3] == ("sacct", "-nP", "-j") and len(values) == 5:
        if re.fullmatch(r"[0-9]+(?:_[0-9]+)?", values[3]) is None or not values[4].startswith("--format="):
            raise CommandPolicyError("unsupported sacct query")
        return values
    if values[:4] == ("sacct", "-X", "-nP", "-j") and len(values) == 6:
        if re.fullmatch(r"[0-9]+(?:_[0-9]+)?", values[4]) is None or not values[5].startswith("--format="):
            raise CommandPolicyError("unsupported historical sacct query")
        return values
    if values[:4] == ("sacctmgr", "-nP", "show", "assoc") and len(values) == 7:
        if values[4] != "where" or not values[5].startswith("user="):
            raise CommandPolicyError("unsupported sacctmgr association query")
        if re.fullmatch(r"user=[A-Za-z0-9_.-]+", values[5]) is None:
            raise CommandPolicyError("unsafe sacctmgr username")
        if values[6] != "format=User,Account,Partition,DefaultQOS,QOS":
            raise CommandPolicyError("unsupported sacctmgr format")
        return values
    if values[:3] == ("df", "-P", "-h") and len(values) == 4 and values[3].startswith("/"):
        return values
    if values[:2] == ("stat", "-c") and len(values) == 4 and values[3].startswith("/"):
        if values[2] not in {"%F", "%a", "%U:%G", "%F|%a|%U:%G|%s", "%d"}:
            raise CommandPolicyError("unsupported stat format")
        return values
    if values[:3] == ("stat", "-f", "-c") and len(values) == 5 and values[3] == "%T" and values[4].startswith("/"):
        return values
    if values[:1] == ("test",) and len(values) == 3 and values[1] in {"-d", "-e", "-f", "-L", "-r", "-w", "-x"} and values[2].startswith("/"):
        return values
    if values[:2] in {("scontrol", "show"), ("df", "-P")}:
        if values[0] == "scontrol" and values[2:] not in {("config",), ("partition",)}:
            raise CommandPolicyError("unsupported scontrol query")
        return values
    if values[:2] == ("sinfo", "--format") and len(values) == 3:
        return values
    if allow_test_only and values == ("sbatch", "--test-only"):
        return values
    raise CommandPolicyError(f"command is not in the provider read-only allowlist: {values[0]}")


def validate_mutating_command(argv: Sequence[str]) -> tuple[str, ...]:
    values = tuple(str(item) for item in argv)
    fixed_output_probe = len(values) == 13 and values[-1] == CONTAINER_OUTPUT_BIND_DIAGNOSTIC
    r8_output_probe = (
        len(values) == 13
        and values[0].startswith("/")
        and values[0].endswith("/singularity")
        and values[1:3] == ("exec", "--containall")
        and values[3] == "--pwd"
        and values[5] == "--bind"
        and values[6].endswith(":/outputs:rw")
        and values[7] == "--env"
        and values[-3:] == ("python3", "-c", values[-1])
        and "CORA-R8-PREFLIGHT:" in values[-1]
    )
    if not values or (
        any(any(char in item for char in (";", "|", "&", "`", "\n", "\r")) for item in values)
        and not fixed_output_probe
        and not r8_output_probe
    ):
        raise CommandPolicyError("empty or shell-metacharacter command rejected")
    if values[:3] == ("mkdir", "-p", "-m") and len(values) == 5:
        if values[3] != "700":
            raise CommandPolicyError("staging directories must use mode 700")
        return (values[0], values[1], values[2], values[3], _safe_absolute_path(values[4]))
    if values[:2] == ("mkdir", "-m") and len(values) == 4:
        if values[2] != "700":
            raise CommandPolicyError("private output directories must use mode 700")
        return (values[0], values[1], values[2], _safe_absolute_path(values[3]))
    if values[:2] == ("mkdir", "-p") and len(values) >= 3:
        return (values[0], values[1], *(_safe_absolute_path(value) for value in values[2:]))
    if values[:1] == ("chmod",) and len(values) == 3:
        if values[1] not in {"600", "00700", "=700"}:
            raise CommandPolicyError("unsupported private chmod mode")
        return (values[0], values[1], _safe_absolute_path(values[2]))
    if values[:2] == ("ln", "-T") and len(values) == 4:
        return (values[0], values[1], _safe_absolute_path(values[2]), _safe_absolute_path(values[3]))
    if (
        len(values) == 13
        and values[0].startswith("/")
        and values[0].endswith("/singularity")
        and values[1:3] == ("exec", "--containall")
        and values[3] == "--pwd"
        and values[5] == "--bind"
        and values[6].endswith(":/outputs:rw")
        and values[7] == "--env"
        and values[-3:] == ("python3", "-c", CONTAINER_OUTPUT_BIND_DIAGNOSTIC)
    ):
        _safe_absolute_path(values[0])
        _safe_absolute_path(values[4])
        bind_host = values[6][:-len(":/outputs:rw")]
        _safe_absolute_path(bind_host)
        _safe_absolute_path(values[9])
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*=[A-Za-z0-9_.:/-]+(?:,[A-Za-z_][A-Za-z0-9_]*=[A-Za-z0-9_.:/-]+)*", values[8]):
            raise CommandPolicyError("unsafe writable output diagnostic mapping")
        return values
    if r8_output_probe:
        _safe_absolute_path(values[0])
        _safe_absolute_path(values[4])
        bind_host = values[6][:-len(":/outputs:rw")]
        _safe_absolute_path(bind_host)
        _safe_absolute_path(values[9])
        probe_match = re.search(r"Path\('/outputs/(\.cora_r8_preflight_[0-9]{8}T[0-9]{6}Z)'\)", values[-1])
        if probe_match is None or values[-1] != _r8_preflight_code(probe_match.group(1)):
            raise CommandPolicyError("unsupported R8 output preflight shape")
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*=[A-Za-z0-9_.:/-]+(?:,[A-Za-z_][A-Za-z0-9_]*=[A-Za-z0-9_.:/-]+)*", values[8]):
            raise CommandPolicyError("unsafe R8 output preflight mapping")
        return values
    if len(values) == 4 and values[0].startswith("/") and values[0].endswith("/singularity") and values[1] == "build":
        _safe_absolute_path(values[0])
        _safe_absolute_path(values[2])
        if not values[3].startswith("oci-archive://"):
            raise CommandPolicyError("only oci-archive conversion is allowed")
        _safe_absolute_path(values[3].removeprefix("oci-archive://"))
        return values
    if values == ("sbatch",):
        return values
    if values[:1] == ("sbatch",) and len(values) == 2:
        return (values[0], _safe_absolute_path(values[1]))
    if values[:2] == ("rm", "-rf") and len(values) == 3:
        safe = _safe_absolute_path(values[2])
        if safe.startswith("/tmp/cora-r7-output-bind-probe-") or re.search(
            r"/\.cora-model-stage-[A-Za-z0-9][A-Za-z0-9_.:-]*$", safe
        ):
            return values
        raise CommandPolicyError("cleanup path is not provider-owned")
        return values
    if values[:2] == ("rm", "-f") and len(values) == 3:
        safe = _safe_absolute_path(values[2])
        if re.search(r"\.cora-stage-[A-Za-z0-9][A-Za-z0-9_.-]*\.tmp$", safe):
            return values
        if re.fullmatch(r"/gpfs/scratch/.*/\.cora_r8_preflight_[0-9]{8}T[0-9]{6}Z", safe):
            return values
        if re.search(r"/\.cora-model-stage-[A-Za-z0-9][A-Za-z0-9_.:-]*$", safe):
            return values
        raise CommandPolicyError("cleanup path is not a provider-owned temporary")
    if (
        len(values) == 8
        and values[0] == "tar"
        and values[1] == "-xf"
        and values[3] == "-C"
        and values[5] == "--no-same-owner"
        and values[6:] == ("--no-same-permissions", "--")
    ):
        return (
            values[0], values[1], _safe_absolute_path(values[2]), values[3],
            _safe_absolute_path(values[4]), values[5], values[6], values[7],
        )
    raise CommandPolicyError(f"command is not in the provider mutation allowlist: {values[0]}")


def build_sbatch_test_only_command() -> tuple[str, ...]:
    """Build the stdin-based Slurm dry-validation command.

    Slurm reads the submitted script from stdin when no script pathname is
    supplied.  Passing ``-`` is site-dependent and is rejected by MN5.
    """

    return validate_read_only_command(("sbatch", "--test-only"), allow_test_only=True)
