#!/usr/bin/env python3
"""Check and run the edit-computable commands declared in .github/covering.toml."""

import argparse
from collections import defaultdict, deque
from dataclasses import dataclass
import os
from pathlib import Path
import re
import subprocess
import sys


WORKFLOW = '.github/workflows/ci.yml'
DECLARATION = '.github/covering.toml'
ACTION_NAME = r'[\w.-]+/[\w.-]+(?:/[\w.-]+)*'
REUSABLE = re.compile(r'\./\.github/workflows/[\w.-]+\.ya?ml')
ENV_NAME = re.compile(r'[A-Za-z_][A-Za-z0-9_]*')
RUNNER_PREFIXES = ('GITHUB_', 'RUNNER_')
RUNNER_REFERENCE = re.compile(r'\$\{?(?:GITHUB_|RUNNER_)|\$\{\{')


class Refusal(ValueError):
    """A diagnostic with a repository-relative source and no command text."""


def read(repo, source):
    path = repo / source
    try:
        if path.resolve() != path:
            raise Refusal(f'{source}: expected a file within the repository without symlinks')
        return path.read_text(encoding='utf-8')
    except (OSError, UnicodeError):
        raise Refusal(f'{source}: cannot read UTF-8 file') from None


def env_mapping(value, location):
    value = mapping(value, location)
    if any(not ENV_NAME.fullmatch(name) or not isinstance(text, str) or '\0' in text
           for name, text in value.items()):
        raise Refusal(f'{location}: expected environment names and string values')
    return value


@dataclass(frozen=True)
class Command:
    run: str
    env: dict


def declaration_array(fields, name):
    entries = fields.get(name, [])
    if not isinstance(entries, list):
        raise Refusal(f'{DECLARATION}: {name} must be an array')
    return entries


def declaration_entries(fields, name, keys):
    entries = declaration_array(fields, name)
    for index, entry in enumerate(entries, 1):
        location = f'{DECLARATION}: {name}[{index}]'
        if not isinstance(entry, dict):
            raise Refusal(f'{location}: expected a table')
        if entry.keys() - keys:
            raise Refusal(f'{location}: unexpected field')
        if any(not isinstance(value, str) for value in entry.values()):
            raise Refusal(f'{location}: expected string values')
    return entries


def declaration(repo):
    import tomllib

    try:
        fields = tomllib.loads(read(repo, DECLARATION))
    except tomllib.TOMLDecodeError:
        raise Refusal(f'{DECLARATION}: invalid TOML') from None
    if fields.keys() - {'gate', 'setup', 'ci_only', 'ignore_env'}:
        raise Refusal(f'{DECLARATION}: unexpected field')
    if 'gate' not in fields:
        raise Refusal(f'{DECLARATION}: missing gate array')
    commands = []
    for index, entry in enumerate(declaration_array(fields, 'gate'), 1):
        location = f'{DECLARATION}: gate[{index}]'
        if isinstance(entry, str):
            entry = {'run': entry}
        elif not isinstance(entry, dict):
            raise Refusal(f'{location}: expected a string or table')
        if entry.keys() - {'run', 'env'}:
            raise Refusal(f'{location}: expected run and optional env')
        run = entry.get('run')
        if not isinstance(run, str) or not run.strip() or '\0' in run:
            raise Refusal(f'{location}: requires a non-empty shell command')
        env = env_mapping(entry.get('env', {}), f'{location} env')
        if any('\x24{{' in value for value in env.values()):
            raise Refusal(f'{location}: env expression requires a CI-only entry for the step')
        if any(name.startswith(RUNNER_PREFIXES) for name in env):
            raise Refusal(f'{location}: runner environment names require a CI-only entry for the step')
        commands.append(Command(run, env))
    setup = declaration_array(fields, 'setup')
    if any(not isinstance(action, str) or not re.fullmatch(ACTION_NAME, action) for action in setup):
        raise Refusal(f'{DECLARATION}: setup entries must be action names without a ref')
    exceptions = declaration_entries(fields, 'ci_only', {'job', 'step', 'reason'})
    ignored = declaration_entries(fields, 'ignore_env', {'name', 'reason'})
    return commands, set(setup), exceptions, ignored


def workflow_loader():
    try:
        import yaml
    except ImportError:
        raise Refusal('covering parity: PyYAML is required for check') from None

    class WorkflowLoader(yaml.BaseLoader):
        def compose_node(self, parent, index):
            event = self.peek_event()
            for field in ('anchor', 'tag'):
                if getattr(event, field, None) is not None:
                    kind = 'alias' if isinstance(event, yaml.AliasEvent) else field
                    raise yaml.YAMLError(event.start_mark, f'{kind} is unsupported')
            return super().compose_node(parent, index)

        def construct_mapping(self, node, deep=False):
            keys = set()
            for key, _ in node.value:
                if not isinstance(key, yaml.ScalarNode):
                    raise yaml.YAMLError(key.start_mark, 'mapping key must be a scalar')
                if key.value == '<<' or key.value in keys:
                    kind = 'merge key' if key.value == '<<' else 'duplicate key'
                    raise yaml.YAMLError(key.start_mark, f'{kind} is unsupported')
                keys.add(key.value)
            return super().construct_mapping(node, deep=deep)

    def load(text, source):
        try:
            return yaml.load(text, Loader=WorkflowLoader)
        except yaml.MarkedYAMLError as exc:
            mark = exc.problem_mark or exc.context_mark
            line = mark.line + 1 if mark else 1
            raise Refusal(f'{source}:{line}: invalid YAML') from None
        except yaml.YAMLError as exc:
            if len(exc.args) == 2:  # Refusals raised by WorkflowLoader above.
                mark, message = exc.args
                raise Refusal(f'{source}:{mark.line + 1}: {message}') from None
            raise Refusal(f'{source}:1: invalid YAML') from None
        except RecursionError:
            raise Refusal(f'{source}:1: YAML nesting is too deep') from None

    return load


def mapping(value, location):
    if not isinstance(value, dict):
        raise Refusal(f'{location}: expected a mapping')
    return value


@dataclass(frozen=True)
class Step:
    source: str
    job: str
    label: str
    addressable: bool
    run: str
    uses: str
    env: dict
    inherited_env: frozenset

    @property
    def location(self):
        return f'{self.source}: {self.job} / {self.label}'


class Workflow:
    def __init__(self, repo):
        self.repo = repo
        self.load = workflow_loader()
        self.marked = False

    def document(self, source, parents):
        if source in parents:
            raise Refusal(f'{source}: recursive workflow or action reference')
        return mapping(self.load(read(self.repo, source), source), source)

    def jobs(self, source=WORKFLOW, caller='', inherited=False, parents=()):
        workflow = self.document(source, parents)
        jobs = mapping(workflow.get('jobs'), f'{source}: jobs')
        workflow_env = env_mapping(workflow.get('env', {}), f'{source}: env')
        for job_id, value in jobs.items():
            job = f'{caller}/{job_id}' if caller else job_id
            location = f'{source}: {job}'
            spec = mapping(value, location)
            env = env_mapping(spec.get('env', {}), f'{location} env')
            marked = inherited or env.get('GATE_CLASS') == 'edit-computable'
            self.marked |= marked
            uses = spec.get('uses')
            if uses is not None and not isinstance(uses, str):
                raise Refusal(f'{location}: uses must be a string')
            if uses and REUSABLE.fullmatch(uses):
                yield from self.jobs(uses[2:], job, marked, (*parents, source))
            elif uses is not None and uses.startswith('./'):
                raise Refusal(f'{location}: invalid local reusable workflow path')
            elif marked:
                steps = [spec] if uses is not None else spec.get('steps')
                job_env = env.keys() - {'GATE_CLASS'}
                yield from self.steps(steps, source, job, (*parents, source),
                                      frozenset(workflow_env.keys() | job_env))

    def steps(self, steps, source, job, parents, inherited_env):
        if not isinstance(steps, list) or not steps:
            raise Refusal(f'{source}: {job}: expected a non-empty steps sequence')
        for number, value in enumerate(steps, 1):
            step = mapping(value, f'{source}: {job} / step {number}')
            name = step.get('name', step.get('id', ''))
            if not isinstance(name, str):
                raise Refusal(f'{source}: {job} / step {number}: name or id must be a string')
            label = name or f'step {number}'
            location = f'{source}: {job} / {label}'
            command, uses = step.get('run'), step.get('uses')
            env = env_mapping(step.get('env', {}), f'{location} env')
            payload = command if 'run' in step else uses
            if ('run' in step) == ('uses' in step) or not isinstance(payload, str) or not payload.strip():
                raise Refusal(f'{location}: expected exactly one non-empty run or uses string')
            if uses and uses.startswith('./'):
                action = self.action_path(uses, location)
                document = self.document(action, parents)
                runs = mapping(document.get('runs'), f'{action}: {job} runs')
                if runs.get('using') != 'composite':
                    raise Refusal(f'{location}: local action must be composite')
                yield from self.steps(runs.get('steps'), action, job, (*parents, action),
                                      inherited_env | env.keys())
            else:
                yield Step(source, job, label, bool(name), command, uses, env, inherited_env)

    def action_path(self, uses, location):
        parts = uses[2:].split('/')
        if any(not re.fullmatch(r'[\w.-]+', part) or part in ('.', '..') for part in parts):
            raise Refusal(f'{location}: invalid local composite action path')
        for name in ('action.yml', 'action.yaml'):
            source = '/'.join([*parts, name])
            if (self.repo / source).is_file():
                return source
        raise Refusal(f'{location}: missing local composite action metadata')


def normalized(command):
    command = re.sub(r'(?<!\\)((?:\\\\)*)\\\n', r'\1', command)
    return '\n'.join(line.rstrip(' \t') for line in command.split('\n')).rstrip('\n')


def exclusions(steps, exceptions, findings):
    addresses = defaultdict(list)
    for index, step in enumerate(steps):
        if step.addressable:
            addresses[step.job, step.label].append(index)
    for matches in addresses.values():
        if len(matches) > 1:
            for index in matches:
                findings.append(f'{steps[index].location}: ambiguous gate step name or id')

    excluded = set()
    for index, entry in enumerate(exceptions, 1):
        location = f'{DECLARATION}: ci_only[{index}]'
        missing = [key for key in ('job', 'step', 'reason') if not entry.get(key, '').strip()]
        if missing:
            findings.append(f'{location}: requires a non-empty ' + ', '.join(missing))
            continue
        label = (entry['job'], entry['step'])
        location += f' {label[0]} / {label[1]}'
        matches = addresses.get(label, [])
        if not matches:
            findings.append(f'{location}: matches no gate step')
        elif len(matches) == 1:
            step, = matches
            if step in excluded:
                findings.append(f'{location}: repeated CI-only entry')
            excluded.add(step)
    return excluded


def ignored_names(entries, findings):
    names = set()
    for index, entry in enumerate(entries, 1):
        location = f'{DECLARATION}: ignore_env[{index}]'
        name = entry.get('name', '')
        if name == 'GATE_CLASS':
            findings.append(f'{location}: GATE_CLASS is the gate marker; remove it')
        elif not ENV_NAME.fullmatch(name):
            findings.append(f'{location}: requires an environment variable name')
        elif not entry.get('reason', '').strip():
            findings.append(f'{location}: requires a non-empty reason')
        elif name in names:
            findings.append(f'{location}: repeated environment variable name')
        else:
            names.add(name)
    return names


def check(repo, commands, setup, exceptions, ignored):
    workflow = Workflow(repo)
    steps = list(workflow.jobs())
    if not workflow.marked:
        return [f'{WORKFLOW}: no edit-computable gate job']

    findings = []
    excluded = exclusions(steps, exceptions, findings)
    ignore = ignored_names(ignored, findings)
    positions = defaultdict(deque)
    for index, command in enumerate(commands, 1):
        positions[normalized(command.run)].append(index)
    last = 0
    for index, step in enumerate(steps):
        if index in excluded:
            continue
        if step.uses:
            action, separator, ref = step.uses.partition('@')
            if not (separator and ref and re.fullmatch(ACTION_NAME, action)):
                findings.append(f'{step.location}: expected an external action with a ref or a CI-only entry')
            elif action not in setup:
                findings.append(f'{step.location}: undeclared external action {action}')
        else:
            if RUNNER_REFERENCE.search(step.run):
                findings.append(f'{step.location}: runner reference in run; rewrite portably or declare CI-only with a reason')
            if any('\x24{{' in value for value in step.env.values()):
                findings.append(f'{step.location}: env expression requires a CI-only entry')
            if any(name.startswith(RUNNER_PREFIXES) for name in step.env):
                findings.append(f'{step.location}: runner environment names require a CI-only entry')
            inherited = step.inherited_env - step.env.keys() - ignore
            if inherited:
                findings.append(f'{step.location}: inherited env requires overrides or ignore_env reasons for '
                                + ', '.join(sorted(inherited)))
            matches = positions.get(normalized(step.run))
            if not matches:
                findings.append(f'{step.location}: undeclared run command')
                continue
            position = matches.popleft()
            if step.env != commands[position - 1].env:
                findings.append(f'{step.location}: step env differs from gate[{position}]')
            if position < last:
                findings.append(f'{step.location}: gate[{position}] is out of order')
            last = max(last, position)
    for position in sorted(index for indexes in positions.values() for index in indexes):
        findings.append(f'{DECLARATION}: gate[{position}] is stale; no corresponding run step')
    return findings


class Arguments(argparse.ArgumentParser):
    def error(self, message):
        # This distributed CLI has a fixed grammar and no local diagnostic dependencies.
        super().error('expected check or gate, optionally followed by --repo PATH')


def main():
    if sys.version_info < (3, 11):
        print(f'covering parity: Python 3.11 or later is required (found {sys.version.split()[0]})', file=sys.stderr)
        return 1
    parser = Arguments(prog='covering_parity.py', description=__doc__)
    parser.add_argument('command', choices=('check', 'gate'))
    parser.add_argument('--repo', type=Path, default=Path.cwd())
    args = parser.parse_args()
    try:
        repo = args.repo.resolve()
        commands, setup, exceptions, ignored = declaration(repo)
        if args.command == 'check':
            findings = check(repo, commands, setup, exceptions, ignored)
            for finding in findings:
                print(finding.replace('\n', r'\n').replace('\r', r'\r'), file=sys.stderr)
            return int(bool(findings))
        ambient = {name: value for name, value in os.environ.items() if not name.startswith(RUNNER_PREFIXES)}
        for command in commands:
            result = subprocess.run(['bash', '-eo', 'pipefail', '-c', command.run], cwd=repo,
                                    env={**ambient, **command.env})
            if result.returncode:
                return result.returncode if result.returncode > 0 else 128 - result.returncode
        return 0
    except Refusal as exc:
        print(exc, file=sys.stderr)
    except (OSError, RuntimeError):
        print('covering parity: cannot resolve the repository or start bash', file=sys.stderr)
    return 1


if __name__ == '__main__':
    sys.exit(main())
