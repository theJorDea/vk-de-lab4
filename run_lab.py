import argparse
import contextlib
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import tarfile
import time
import uuid

import psutil


ROOT = Path(__file__).resolve().parent
PORTS = (22181, 22182, 22183)
HOSTS = ','.join(f'127.0.0.1:{port}' for port in PORTS)
ARCHIVE_SHA512 = ('e999626df06de30dc8bb53bb51da9bb786b1658406adafc6b92f104d72ca25e869f'
                  '70a57c83a726f8b9558cc0fb519fc20f201aa5d6da09884bc4be5fe6dd3b0')


def status(port):
    try:
        with socket.create_connection(('127.0.0.1', port), timeout=0.7) as conn:
            conn.sendall(b'srvr')
            with conn.makefile('r', encoding='utf-8', errors='replace') as stream:
                value = stream.read()
            role = re.search(r'Mode: (leader|follower)', value)
            return role[1] if role else 'not serving'
    except OSError:
        return 'unreachable'


def wait_for(predicate, description, seconds=45):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        if value := predicate():
            return value
        time.sleep(0.1)
    raise TimeoutError(description)


def completed(process, seconds=30):
    code = process.wait(timeout=seconds)
    if code:
        raise RuntimeError(f'PID {process.pid} exited with code {code}. See logs.')


def log_command(path, args, stdin=None):
    with path.open('w', encoding='utf-8') as output:
        print('$ ' + subprocess.list2cmdline([str(x) for x in args]), file=output, flush=True)
        if stdin:
            print(stdin, file=output, flush=True)
        env = dict(os.environ, ZOO_LOG4J_PROP='WARN,CONSOLE')
        return subprocess.run(args, input=stdin, encoding='utf-8', stdout=output,
                              stderr=subprocess.STDOUT, timeout=25, env=env)


def spawn(path, args, cwd, fencing='0', interactive=False):
    with path.open('a', encoding='utf-8') as output:
        print('$ ' + subprocess.list2cmdline([str(x) for x in args]), file=output, flush=True)
        return subprocess.Popen(args, cwd=cwd, env=dict(os.environ, FENCING=fencing),
                                stdin=subprocess.PIPE if interactive else subprocess.DEVNULL,
                                stdout=output, stderr=subprocess.STDOUT)


def line_with(path, token, process=None):
    for line in path.read_text(encoding='utf-8', errors='replace').splitlines():
        if token in line:
            return line
    if process is not None and process.poll() is not None:
        raise RuntimeError(f'Exited before {token}. See {path}')
    return None


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def stop(process):
    if process.poll() is None:
        process.terminate()
        process.wait(timeout=10)


def run(args):
    with args.archive.open('rb') as binary:
        require(hashlib.file_digest(binary, 'sha512').hexdigest() == ARCHIVE_SHA512,
                'Archive differs from the official Apache ZooKeeper 3.9.6 binary SHA-512')
    for port in (*PORTS, 22881, 22882, 22883, 23881, 23882, 23883):
        with socket.socket() as test:
            if os.name == 'nt':
                test.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            test.bind(('127.0.0.1', port))
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    runtime = ROOT / '.runtime' / out.name
    runtime.mkdir(parents=True, exist_ok=False)
    dist = runtime / 'apache-zookeeper-3.9.6-bin'
    with tarfile.open(args.archive) as archive:
        archive.extractall(runtime, filter='data')
    jars = dist / 'lib'
    require(any(jars.glob('zookeeper-3.9.6.jar')), f'ZooKeeper jars missing: {jars}')
    javac = shutil.which('javac')
    require(javac is not None, 'Java 17 JDK not found on PATH')
    jdk = Path(javac).resolve().parent
    java = jdk / ('java.exe' if os.name == 'nt' else 'java')
    compiler = jdk / ('javac.exe' if os.name == 'nt' else 'javac')
    classpath = os.pathsep.join(map(str, (runtime, dist / 'conf', jars / '*', dist / '*')))
    jvm = [str(java), '-Xms24m', '-Xmx128m', '-Dfile.encoding=UTF-8',
           '-Dorg.slf4j.simpleLogger.defaultLogLevel=warn', '-cp', classpath]
    coord = jvm + ['Coordinator']
    cli_jars = [p for p in sorted(jars.glob('*.jar')) if not p.name.startswith('jline')]
    cli_classpath = os.pathsep.join(map(str, (dist / 'conf', *cli_jars, *dist.glob('*.jar'))))
    cli = [*jvm[:-1], cli_classpath, 'org.apache.zookeeper.ZooKeeperMain',
           '-server', HOSTS, '-timeout', '10000', '-waitforconnection']
    lab3 = args.lab3.resolve()
    dataset = lab3 / 'data' / 'hh-it-ai.ndjson'
    reference = lab3 / 'runs' / 'combined' / 'skills-2.csv'
    require(dataset.is_file() and reference.is_file(), 'Lab 3 NDJSON or frequency CSV missing')
    with (out / 'sha256.txt').open('w', encoding='utf-8') as hashes:
        for path in (args.archive, dataset, reference):
            print(hashlib.sha256(path.read_bytes()).hexdigest(), path.name, file=hashes)
    completed_code = log_command(out / 'compile.log', [str(compiler), '-encoding', 'UTF-8',
                                 '-cp', classpath, '-d', str(runtime), str(ROOT / 'Coordinator.java')])
    completed_code.check_returncode()
    token = uuid.uuid4().hex[:12]
    configs = {}
    for index in range(1, 4):
        state = runtime / f'zk{index}'
        conf = state / 'conf'
        conf.mkdir(parents=True)
        data = state / 'data'
        data.mkdir()
        shutil.copyfile(ROOT / 'conf' / f'zk{index}' / 'myid', data / 'myid')
        config = conf / 'zoo.cfg'
        original = (ROOT / 'conf' / f'zk{index}' / 'zoo.cfg').read_text(encoding='utf-8')
        config.write_text(original.replace('dataDir=../data', f'dataDir=zk{index}/data'), encoding='utf-8')
        configs[index] = config
    all_processes = []

    def server(index):
        process = spawn(out / f'zk{index}.log',
                        jvm + [f'-Dzookeeper.log.dir={out}', '-Dzookeeper.root.logger=WARN,CONSOLE',
                               'org.apache.zookeeper.server.quorum.QuorumPeerMain', str(configs[index])], runtime)
        all_processes.append(process)
        return process

    roles_log = out / 'quorum.log'

    def log_roles(label):
        roles = [status(port) for port in PORTS]
        with roles_log.open('a', encoding='utf-8') as output:
            print(datetime.now(timezone.utc).isoformat(), 'srvr', label,
                  dict(zip(PORTS, roles)), file=output)
        return roles

    def healthy(total):
        roles = [status(port) for port in PORTS]
        return roles.count('leader') == 1 and roles.count('follower') == total - 1

    try:
        servers = {index: server(index) for index in configs}
        wait_for(lambda: healthy(3), 'Three-server quorum election')
        roles = log_roles('3 servers')
        leader = roles.index('leader') + 1
        follower = roles.index('follower') + 1
        log_command(out / 'probe-3.log', coord + ['probe', HOSTS, f'/probe-{token}-3']).check_returncode()
        stop(servers[leader])
        wait_for(lambda: healthy(2), 'Two-server quorum election')
        log_roles(f'2 servers, stopped former leader zk{leader}')
        log_command(out / 'probe-2.log', coord + ['probe', HOSTS, f'/probe-{token}-2']).check_returncode()
        stop(servers[follower])
        wait_for(lambda: not any(status(port) in ('leader', 'follower') for port in PORTS),
                 'Remaining peer must lose quorum')
        log_roles(f'1 server, additionally stopped zk{follower}')
        result = log_command(out / 'probe-1.log', coord + ['probe', HOSTS, f'/probe-{token}-1'])
        require(result.returncode != 0 and 'No session:' in (out / 'probe-1.log').read_text(encoding='utf-8'),
                'Expected a failed ZooKeeper session without majority')
        servers[leader], servers[follower] = server(leader), server(follower)
        wait_for(lambda: healthy(3), 'Quorum restoration')
        log_roles('3 servers restored')
        log_command(out / 'probe-restored.log', coord + ['probe', HOSTS, f'/probe-{token}-restored']).check_returncode()

        node = f'/ephemeral-{token}'
        owner_log = out / 'ephemeral-owner.log'
        owner = spawn(owner_log, cli, runtime, interactive=True)
        all_processes.append(owner)
        wait_for(lambda: line_with(owner_log, 'SyncConnected', owner), 'Owner zkCli connect')
        owner.stdin.write(f'create -e {node} demo\n'.encode())
        owner.stdin.flush()
        wait_for(lambda: line_with(owner_log, f'Created {node}', owner), 'Ephemeral creation')
        before = out / 'ephemeral-before.log'
        log_command(before, cli + ['get', '-s', node]).check_returncode()
        proof = re.search(r'ephemeralOwner\s*=\s*(0x[0-9a-f]+)', before.read_text(encoding='utf-8'), re.I)
        require(proof is not None and int(proof[1], 16) != 0, 'Client did not observe an ephemeral owner')
        owner.stdin.write(b'quit\n')
        owner.stdin.close()
        completed(owner)
        after = out / 'ephemeral-after.log'
        log_command(after, cli + ['get', node])
        require('Node does not exist' in after.read_text(encoding='utf-8'), 'Ephemeral node was not removed')

        summaries = []
        for fencing in ('0', '1'):
            case = out / f'fencing-{fencing}'
            case.mkdir()
            root = f'/lab4-{token}-{fencing}'
            resume = runtime / f'resume-{fencing}'
            log_command(case / 'init.log', coord + ['init', HOSTS, root]).check_returncode()
            logs = {name: case / f'coordinator-{name}.log' for name in ('A', 'B')}

            def coordinator(name):
                process = spawn(logs[name], coord + ['run', HOSTS, root, name, sys.executable,
                                str(ROOT / 'pairs_worker.py'), str(lab3), str(dataset), str(resume)], runtime, fencing)
                all_processes.append(process)
                return process

            primary = coordinator('A')
            wait_for(lambda: line_with(logs['A'], 'A LEADER epoch=1 session_ms=10000', primary), 'Initial leadership')
            backup = coordinator('B')
            wait_for(lambda: line_with(logs['B'], 'B STANDBY', backup), 'Backup stands by')
            wait_for(lambda: line_with(logs['A'], 'A PAUSE_POINT next_chunk=5', primary), 'Persisted checkpoint')
            handle = psutil.Process(primary.pid)
            handle.suspend()
            paused = datetime.now(timezone.utc)
            start = time.monotonic()
            timings = case / 'pause.log'
            try:
                timings.write_text(f'{paused.isoformat()} SUSPEND A pid={primary.pid}\n', encoding='utf-8')
                election = wait_for(lambda: line_with(logs['B'], 'B LEADER epoch=2 session_ms=10000', backup),
                                    'Backup leadership after lease expiration', 30)
                completed(backup)
                require('B RESTORE next_chunk=5' in logs['B'].read_text(encoding='utf-8'), 'Wrong recovery checkpoint')
                time.sleep(max(0, 40 - (time.monotonic() - start)))
            finally:
                try:
                    resume.touch()
                finally:
                    handle.resume()
                    with timings.open('a', encoding='utf-8') as output:
                        print(datetime.now(timezone.utc).isoformat(), 'RESUME A', file=output)
            completed(primary)
            lag = (datetime.fromisoformat(election.split()[0].replace('Z', '+00:00')) - paused).total_seconds()
            inspect = case / 'inspect.log'
            log_command(inspect, coord + ['inspect', HOSTS, root, str(reference), str(case)]).check_returncode()
            expected = (
                'POINTER version=1 value=B:2 results=B' if fencing == '1'
                else 'POINTER version=2 value=A:1 results=A,B'
            )
            require(expected in inspect.read_text(encoding='utf-8'), 'Unexpected final result pointer')
            a = logs['A'].read_text(encoding='utf-8')
            b = logs['B'].read_text(encoding='utf-8')
            require('B записал результат' in b and ('A BadVersionError' if fencing == '1' else 'A записал результат') in a,
                    'Missing publication evidence')
            summary = dict(fencing=int(fencing), paused_at=paused.isoformat(),
                           leader_event=election, failover_s=round(lag, 3), checkpoint=5, pointer=expected)
            summaries.append(summary)
            (out / 'summary.json').write_text(json.dumps(summaries, ensure_ascii=False, indent=2), encoding='utf-8')
            print(json.dumps(summary, ensure_ascii=False), flush=True)
    finally:
        for process in reversed(all_processes):
            with contextlib.suppress(OSError, subprocess.TimeoutExpired):
                stop(process)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Run the local three-server ZooKeeper experiment')
    parser.add_argument('--archive', type=Path, required=True)
    parser.add_argument('--lab3', type=Path, default=ROOT.parent / 'vk-de-lab3')
    parser.add_argument('--output', type=Path,
                        default=ROOT / 'logs' / datetime.now().strftime('%Y%m%d-%H%M%S'))
    run(parser.parse_args())
