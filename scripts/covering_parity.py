#!/usr/bin/env python3
"""Check and run the edit-computable commands declared in .github/covering.toml."""

import argparse
from collections import defaultdict, deque
from dataclasses import dataclass
import os
from pathlib import Path
import re
import selectors
import subprocess
import sys
import tempfile


WORKFLOW = '.github/workflows/ci.yml'
DECLARATION = '.github/covering.toml'
ACTION_NAME = r'[\w.-]+/[\w.-]+(?:/[\w.-]+)*'
REUSABLE = re.compile(r'\./\.github/workflows/[\w.-]+\.ya?ml')
ENV_NAME = re.compile(r'[A-Za-z_][A-Za-z0-9_]*')
STARTUP_ENV = {'BASH_ENV', 'ENV', 'SHELLOPTS', 'BASHOPTS'}
REFUSED_ENV = STARTUP_ENV | {'CI', 'PATH', 'POSIXLY_CORRECT'}
REFUSED_ENV_PREFIXES = ('GITHUB_', 'RUNNER_', 'ACTIONS_', 'BASH_FUNC_')
EXPRESSION = '\x24{{'
GATE_CLASS = 'edit-computable'

WORKFLOW_KEYS = {'name', 'run-name', 'on', 'permissions', 'concurrency', 'defaults', 'jobs'}
GATE_JOB_KEYS = {'name', 'runs-on', 'needs', 'env', 'outputs', 'timeout-minutes', 'permissions',
                 'defaults', 'steps'}
CALLER_KEYS = {'name', 'uses', 'needs'}
RUN_STEP_KEYS = {'name', 'id', 'run', 'env', 'shell'}
ACTION_STEP_KEYS = {'name', 'id', 'uses', 'with'}


class PlainScalar(str):
    """YAML text that GitHub may resolve to a non-string value."""


# actions/runner's YamlObjectReader resolves these YAML 1.2 core forms.
RUNNER_NULL = ('', 'null', 'Null', 'NULL', '~')
RUNNER_BOOLEAN = ('true', 'True', 'TRUE', 'false', 'False', 'FALSE')
RUNNER_TYPED_SCALAR = re.compile(
    '|'.join((*RUNNER_NULL, *RUNNER_BOOLEAN)) +
    r'|[-+]?[0-9]+|0o[0-7]+|0x[0-9a-fA-F]+'
    r'|[-+]?(?:\.[0-9]+|[0-9]+(?:\.[0-9]*)?)(?:[eE][-+]?[0-9]+)?'
    r'|[-+]?(?:\.inf|\.Inf|\.INF)|\.nan|\.NaN|\.NAN'
)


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


def string_scalar(value, location):
    if (not isinstance(value, str)
            or isinstance(value, PlainScalar) and RUNNER_TYPED_SCALAR.fullmatch(value)
            or '\0' in value):
        raise Refusal(f'{location}: expected a string scalar')
    if EXPRESSION in value:
        raise Refusal(f'{location}: expressions are not allowed')
    return value


def env_mapping(value, location):
    fields = mapping(value, location)
    env = {}
    for name, text in fields.items():
        # The runner stringifies typed YAML keys before using them as env names.
        if isinstance(name, PlainScalar):
            if name in RUNNER_NULL:
                name = ''
            elif name in RUNNER_BOOLEAN:
                name = name.lower()
        if EXPRESSION in name:
            raise Refusal(f'{location}: expressions are not allowed in environment names')
        if (not ENV_NAME.fullmatch(name) or name in REFUSED_ENV
                or name.startswith(REFUSED_ENV_PREFIXES)):
            raise Refusal(f'{location}: invalid or reserved environment name')
        if name in env:
            raise Refusal(f'{location}: duplicate environment name')
        env[name] = string_scalar(text, f'{location}.{name}')
    return env


def run_scalar(value, location):
    run = string_scalar(value, location)
    if not run.strip():
        raise Refusal(f'{location}: requires a non-empty shell command')
    return run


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
    if fields.keys() - {'gate', 'setup', 'ci_only'}:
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
        run = run_scalar(entry.get('run'), f'{location}: run')
        env = env_mapping(entry.get('env', {}), f'{location} env')
        commands.append(Command(run, env))
    setup = declaration_array(fields, 'setup')
    if any(not isinstance(action, str) or not re.fullmatch(ACTION_NAME, action) for action in setup):
        raise Refusal(f'{DECLARATION}: setup entries must be action names without a ref')
    exceptions = declaration_entries(fields, 'ci_only', {'job', 'step', 'reason'})
    return commands, set(setup), exceptions


# Workflow YAML uses only the single-line and indentation rules below. Keep
# node content out of diagnostics, including when an unsupported token is found.
YAML_UNSUPPORTED_CHAR = re.compile(
    r'[\ufeff\u2028\u2029]|[^\x09\x0a\x20-\x7e\xa0-\ud7ff\ue000-\ufffd\U00010000-\U0010ffff]'
)
YAML_MARKER = re.compile(r'(---|\.\.\.)(?= |\t|$)')
YAML_ESCAPES = {'\\': '\\', '"': '"', '/': '/', 'n': '\n', 't': '\t', 'r': '\r', '0': '\0'}
BLOCK_SCALAR = re.compile(r'[|>][+-]?(?= |\t|$)')


def yaml_pair(pairs, key, value, cursor):
    if key == '<<':
        cursor.refuse('merge key is unsupported')
    if key in pairs:
        cursor.refuse('duplicate key is unsupported')
    pairs[key] = value


class YamlLine:
    """Read tokens on one physical line. Block indentation is handled separately."""

    def __init__(self, source, number, text, eof_line=None):
        self.source = source
        self.number = number
        self.text = text
        self.position = 0
        self.eof_line = eof_line

    def refuse(self, reason='invalid YAML', *, line=None):
        raise Refusal(f'{self.source}:{line or self.number}: {reason}')

    def peek(self):
        return self.text[self.position:self.position + 1]

    def take(self, token):
        if self.peek() != token:
            return False
        self.position += 1
        return True

    def spaces(self):
        while self.take(' '):
            pass
        if self.peek() == '\t':
            self.refuse('tab outside a quoted or block scalar')

    def at_end(self):
        self.spaces()
        return not self.peek() or (
            self.peek() == '#' and (not self.position or self.text[self.position - 1] == ' ')
        )

    def finish(self):
        if not self.at_end():
            self.refuse()
        if '\t' in self.text[self.position:]:
            self.refuse('tab outside a quoted or block scalar')

    def indicator(self, token):
        following = self.text[self.position + 1:self.position + 2]
        return self.peek() == token and following in ('', ' ', '\t')

    def quoted(self):
        quote = self.peek()
        self.position += 1
        chunks = []
        while char := self.peek():
            self.position += 1
            if char == quote:
                if quote == "'" and self.take("'"):
                    chunks.append("'")
                    continue
                return ''.join(chunks)
            if quote == '"' and char == '\\':
                escape = self.peek()
                if not escape:
                    break
                self.position += 1
                if escape == 'u':
                    digits = self.text[self.position:self.position + 4]
                    if not re.fullmatch(r'[0-9A-Fa-f]{4}', digits):
                        self.refuse('invalid Unicode escape')
                    self.position += 4
                    codepoint = int(digits, 16)
                    if 0xD800 <= codepoint <= 0xDFFF:
                        self.refuse('Unicode surrogate escape is unsupported')
                    char = chr(codepoint)
                elif escape in YAML_ESCAPES:
                    char = YAML_ESCAPES[escape]
                else:
                    self.refuse('unsupported double-quoted escape')
            chunks.append(char)
        self.refuse('quoted scalar must be single-line and closed')

    def plain(self, flow):
        char = self.peek()
        properties = {'&': 'anchor', '*': 'alias', '!': 'tag', '%': 'directive'}
        if char in properties:
            self.refuse(f'{properties[char]} is unsupported')
        if self.indicator('?') or (flow and char == '?'):
            self.refuse('mapping key must be a scalar')
        if (not char or char in ',[]{}#|>@`' or self.indicator('-')
                or self.indicator(':') or (flow and char == ':')):
            self.refuse()
        start = self.position
        while char := self.peek():
            following = self.text[self.position + 1:self.position + 2]
            if char == '\t':
                self.refuse('tab outside a quoted or block scalar')
            if char == '#' and self.text[self.position - 1] == ' ':
                break
            if char == ':' and (following in ('', ' ', '\t') or (flow and following in ',[]{}')):
                break
            if flow and char in ',?[]{}':
                break
            self.position += 1
        return PlainScalar(self.text[start:self.position].rstrip(' '))

    def value(self, *, flow=False):
        char = self.peek()
        if char in ('"', "'"):
            return self.quoted()
        if char in ('[', '{'):
            return self.flow(char)
        return self.plain(flow)

    def flow(self, opener):
        self.position += 1
        self.spaces()
        mapping = opener == '{'
        end = '}' if mapping else ']'
        result = {} if mapping else []
        while not self.take(end):
            if not self.peek() or self.peek() == '#':
                self.refuse('invalid YAML: flow collection must be single-line and closed', line=self.eof_line)
            start = self.position
            item = self.value(flow=True)
            self.spaces()
            if mapping:
                if not isinstance(item, str):
                    self.refuse('mapping key must be a scalar')
                value = PlainScalar('')
                if self.take(':'):
                    if self.position - 1 - start > 1024:
                        self.refuse('mapping key exceeds the YAML length limit')
                    self.spaces()
                    if self.peek() not in (',', end):
                        value = self.value(flow=True)
                yaml_pair(result, item, value, self)
            else:
                result.append(item)
            self.spaces()
            if self.take(end):
                break
            if not self.take(','):
                if not self.peek() or self.peek() == '#':
                    self.refuse('invalid YAML: flow collection must be single-line and closed', line=self.eof_line)
                self.refuse('invalid YAML in a flow collection')
            self.spaces()
        return result


class WorkflowYaml:
    def __init__(self, text, source):
        text = text.replace('\r\n', '\n').replace('\r', '\n')
        # BaseLoader treats several Unicode characters as line breaks. Refuse
        # them so physical lines and scalar contents have one interpretation.
        if match := YAML_UNSUPPORTED_CHAR.search(text):
            line = text.count('\n', 0, match.start()) + 1
            reason = 'BOM is unsupported' if match[0] == '\ufeff' else 'unsupported YAML character'
            raise Refusal(f'{source}:{line}: {reason}')
        self.source = source
        self.lines = text.splitlines(keepends=True)
        self.index = 0

    def current(self):
        raw = self.lines[self.index]
        text = raw.removesuffix('\n')
        eof_line = self.index + 2 if self.index + 1 == len(self.lines) and raw.endswith('\n') else None
        return YamlLine(self.source, self.index + 1, text, eof_line=eof_line)

    def next_content(self):
        while self.index < len(self.lines):
            cursor = self.current()
            if not cursor.at_end():
                return cursor
            cursor.finish()
            self.index += 1
        return None

    def document(self):
        cursor = self.next_content()
        explicit = False
        if cursor and YAML_MARKER.match(cursor.text, cursor.position):
            if cursor.position != 0 or not cursor.text.startswith('---'):
                cursor.refuse('unsupported YAML document marker')
            explicit = True
            cursor.position = 3
            cursor.finish()
            self.index += 1
            cursor = self.next_content()
        if cursor is None:
            return '' if explicit else None
        result = self.node(cursor)
        if remaining := self.next_content():
            self.check_marker(remaining)
            remaining.refuse()
        return result

    def check_marker(self, cursor):
        if cursor.position == 0 and YAML_MARKER.match(cursor.text):
            cursor.refuse('unsupported YAML document marker')

    def node(self, cursor, parent_indent=-1):
        self.check_marker(cursor)
        if cursor.indicator('-'):
            return self.sequence(cursor)
        if cursor.peek() in ('|', '>'):
            return self.block_scalar(cursor, parent_indent)
        indent = cursor.position
        item = cursor.value()
        cursor.spaces()
        if cursor.indicator(':'):
            return self.mapping(cursor, item, indent)
        cursor.finish()
        self.index += 1
        return item

    def sequence(self, cursor):
        indent = cursor.position
        result = []
        while cursor and cursor.position == indent and cursor.indicator('-'):
            cursor.position += 1
            if cursor.at_end():
                result.append(self.empty_value(cursor, indent))
            else:
                result.append(self.node(cursor, indent))
            cursor = self.next_content()
        return result

    def mapping(self, cursor, key, indent):
        pairs = {}
        while True:
            if not isinstance(key, str):
                cursor.refuse('mapping key must be a scalar')
            if cursor.position - indent > 1024:
                cursor.refuse('mapping key exceeds the YAML length limit')
            cursor.position += 1
            if cursor.at_end():
                value = self.empty_value(cursor, indent, indentless_sequence=True)
            elif cursor.peek() in ('|', '>'):
                value = self.block_scalar(cursor, indent)
            else:
                value = cursor.value()
                cursor.finish()
                self.index += 1
            yaml_pair(pairs, key, value, cursor)
            cursor = self.next_content()
            if cursor is None or cursor.position != indent or cursor.indicator('-'):
                return pairs
            self.check_marker(cursor)
            key = cursor.value()
            cursor.spaces()
            if not cursor.indicator(':'):
                cursor.refuse()

    def empty_value(self, cursor, indent, *, indentless_sequence=False):
        cursor.finish()
        self.index += 1
        following = self.next_content()
        if following and (
            following.position > indent
            or (indentless_sequence and following.position == indent and following.indicator('-'))
        ):
            return self.node(following, indent)
        return PlainScalar('')

    def block_scalar(self, cursor, parent_indent):
        header = BLOCK_SCALAR.match(cursor.text, cursor.position)
        if not header:
            cursor.refuse('unsupported block scalar indicator')
        cursor.position = header.end()
        cursor.finish()
        style = header[0]
        self.index += 1

        leading = self.index
        while self.index < len(self.lines) and not self.lines[self.index].strip(' \n'):
            self.index += 1
        blanks = self.lines[leading:self.index]
        minimum = max(parent_indent + 1, 1)
        indent = self.current_indent() if self.index < len(self.lines) else 0
        if indent >= minimum:
            for index, raw in enumerate(blanks, leading + 1):
                if len(raw.removesuffix('\n')) > indent:
                    cursor.refuse('invalid YAML: leading blank line is more-indented than block scalar', line=index)
        indent = max(indent, minimum)

        chunks = ['\n' for raw in blanks if raw.endswith('\n')]
        breaks = []
        last_break = ''
        last_more_indented = False
        while self.index < len(self.lines):
            raw = self.lines[self.index]
            stripped = raw.removesuffix('\n')
            line_indent = self.current_indent()
            has_break = raw.endswith('\n')
            if line_indent <= indent and not stripped.strip(' '):
                if has_break:
                    breaks.append('\n')
            elif line_indent < indent:
                break
            else:
                content = stripped[indent:]
                more_indented = content.startswith((' ', '\t'))
                if last_break:
                    if style.startswith('|') or last_more_indented or more_indented:
                        chunks.append(last_break)
                    elif not breaks:
                        chunks.append(' ')
                chunks.extend(breaks)
                breaks.clear()
                chunks.append(content)
                last_break = '\n' if has_break else ''
                last_more_indented = more_indented
            self.index += 1

        if style.endswith('+'):
            return ''.join([*chunks, last_break, *breaks])
        if not last_break and all(chunk == '\n' for chunk in chunks):
            # With no content, clip and strip both discard even leading breaks.
            return ''
        return ''.join(chunks) + ('' if style.endswith('-') else last_break)

    def current_indent(self):
        raw = self.lines[self.index]
        return len(raw) - len(raw.lstrip(' '))


def load_workflow_yaml(text, source):
    try:
        return WorkflowYaml(text, source).document()
    except RecursionError:
        raise Refusal(f'{source}:1: YAML nesting is too deep') from None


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
    fields: dict
    default_shell: str | None

    @property
    def location(self):
        return f'{self.source}: {self.job} / {self.label}'


BASH_DEFAULTS = {'run': {'shell': 'bash'}}


class Workflow:
    def __init__(self, repo, exceptions):
        self.repo = repo
        self.findings = []
        self.marked_jobs = []
        self.ci_only = {(entry['job'], entry['step']) for entry in exceptions
                        if all(entry.get(key, '').strip() for key in ('job', 'step', 'reason'))}

    def document(self, source, parents):
        if source in parents:
            raise Refusal(f'{source}: recursive workflow or action reference')
        return mapping(load_workflow_yaml(read(self.repo, source), source), source)

    def allow_keys(self, fields, allowed, location):
        for key in sorted(fields.keys() - allowed):
            self.findings.append(f'{location}: {key} is not allowed')

    def bash_default(self, fields, location):
        if 'defaults' in fields:
            if fields['defaults'] == BASH_DEFAULTS:
                return 'bash'
            self.findings.append(f'{location}: defaults must be {{run: {{shell: bash}}}}')
        return None

    def check_needs(self, job_id, jobs, source, caller):
        pending = [job_id]
        visited = {job_id}
        while pending:
            spec = jobs[pending.pop()]
            needs = spec.get('needs', [])
            if isinstance(needs, str):
                needs = [needs]
            if not isinstance(needs, list):
                continue
            for dependency in needs:
                if not isinstance(dependency, str) or dependency in visited or dependency not in jobs:
                    continue
                visited.add(dependency)
                pending.append(dependency)
                job = f'{caller}/{dependency}' if caller else dependency
                location = f'{source}: {job}'
                if 'if' in mapping(jobs[dependency], location):
                    self.findings.append(f'{location}: if is not allowed on a gate dependency')

    def jobs(self, gate_steps, source=WORKFLOW, caller='', parents=()):
        workflow = self.document(source, parents)
        jobs = mapping(workflow.get('jobs'), f'{source}: jobs')
        holds_gate = False
        default_shell = None
        for job_id, value in jobs.items():
            job = f'{caller}/{job_id}' if caller else job_id
            location = f'{source}: {job}'
            spec = mapping(value, location)
            env = spec.get('env')
            uses = spec.get('uses')
            if isinstance(env, dict) and env.get('GATE_CLASS') == GATE_CLASS:
                if not holds_gate:
                    self.allow_keys(workflow, WORKFLOW_KEYS, source)
                    default_shell = self.bash_default(workflow, source)
                    holds_gate = True
                self.marked_jobs.append(location)
                self.allow_keys(spec, GATE_JOB_KEYS, location)
                if env != {'GATE_CLASS': GATE_CLASS}:
                    self.findings.append(f'{location}: env may contain only GATE_CLASS: {GATE_CLASS}')
                self.check_needs(job_id, jobs, source, caller)
                shell = self.bash_default(spec, location) or default_shell
                if 'uses' not in spec:
                    gate_steps.extend(self.steps(spec.get('steps'), source, job, (*parents, source), shell))
            elif isinstance(uses, str) and REUSABLE.fullmatch(uses):
                before = len(self.marked_jobs)
                self.jobs(gate_steps, uses[2:], job, (*parents, source))
                if len(self.marked_jobs) != before:
                    self.allow_keys(spec, CALLER_KEYS, location)
                    self.check_needs(job_id, jobs, source, caller)
                    if caller:
                        self.findings.append(f'{location}: a gate may be reached through only one local reusable caller')
            elif isinstance(uses, str) and uses.startswith('./'):
                raise Refusal(f'{location}: invalid local reusable workflow path')

    def steps(self, steps, source, job, parents, default_shell=None):
        if not isinstance(steps, list) or not steps:
            raise Refusal(f'{source}: {job}: expected a non-empty steps sequence')
        for number, value in enumerate(steps, 1):
            position = f'{source}: {job} / step {number}'
            fields = mapping(value, position)
            name = fields.get('name', fields.get('id', ''))
            if not isinstance(name, str):
                raise Refusal(f'{position}: name or id must be a string')
            step = Step(source, job, name or f'step {number}', bool(name), fields, default_shell)
            yield step
            if step.addressable and (job, step.label) in self.ci_only:
                continue

            uses = fields.get('uses')
            if isinstance(uses, str) and uses.startswith('./'):
                self.allow_keys(fields, ACTION_STEP_KEYS, step.location)
                action = self.action_path(uses, step.location)
                document = self.document(action, parents)
                for key in sorted(document.keys() & {'env', 'defaults'}):
                    self.findings.append(f'{action}: {key} is not allowed on a composite action')
                runs = mapping(document.get('runs'), f'{action}: {job} runs')
                if runs.get('using') != 'composite':
                    raise Refusal(f'{step.location}: local action must be composite')
                # Composite steps must set their own shell.
                yield from self.steps(runs.get('steps'), action, job, (*parents, action))

    def action_path(self, uses, location):
        parts = uses[2:].split('/')
        if any(not re.fullmatch(r'[\w.-]+', part) or part in ('.', '..') for part in parts):
            raise Refusal(f'{location}: invalid local composite action path')
        for name in ('action.yml', 'action.yaml'):
            source = '/'.join([*parts, name])
            if (self.repo / source).is_file():
                return source
        raise Refusal(f'{location}: missing local composite action metadata')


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


def check(repo, commands, setup, exceptions):
    workflow = Workflow(repo, exceptions)
    steps = []
    workflow.jobs(steps)
    findings = workflow.findings
    if not workflow.marked_jobs:
        return [f'{WORKFLOW}: no edit-computable gate job']
    if len(workflow.marked_jobs) != 1:
        return [*findings, f'{WORKFLOW}: expected exactly one edit-computable gate job; found '
                + ', '.join(workflow.marked_jobs)]

    excluded = exclusions(steps, exceptions, findings)
    positions = defaultdict(deque)
    for index, command in enumerate(commands, 1):
        positions[command.run].append(index)
    last = 0
    for index, step in enumerate(steps):
        if index in excluded:
            continue
        fields = step.fields
        location = step.location
        if ('run' in fields) == ('uses' in fields):
            findings.append(f'{location}: expected exactly one run or uses key')
            continue
        if 'uses' in fields:
            uses = fields['uses']
            if isinstance(uses, str) and uses.startswith('./'):
                continue
            workflow.allow_keys(fields, ACTION_STEP_KEYS, location)
            action, separator, ref = uses.partition('@') if isinstance(uses, str) else ('', '', '')
            if not (separator and ref and re.fullmatch(ACTION_NAME, action)):
                findings.append(f'{location}: expected an external action with a ref or a CI-only entry')
            elif action not in setup:
                findings.append(f'{location}: undeclared external action {action}')
            elif action.lower() == 'actions/checkout':
                inputs = mapping(fields.get('with', {}), f'{location}: checkout with')
                if any(key.lower() == 'path' or EXPRESSION in key for key in inputs):
                    findings.append(f'{location}: checkout inputs must omit path and be named literally')
        else:
            workflow.allow_keys(fields, RUN_STEP_KEYS, location)
            if fields.get('shell', step.default_shell) != 'bash':
                findings.append(f'{location}: shell must be bash on the step or through defaults')
            run = run_scalar(fields['run'], f'{location}: run')
            env = env_mapping(fields.get('env', {}), f'{location}: env')
            matches = positions.get(run)
            if not matches:
                findings.append(f'{location}: undeclared run command')
                continue
            position = matches.popleft()
            if env != commands[position - 1].env:
                findings.append(f'{location}: step env differs from gate[{position}]')
            if position < last:
                findings.append(f'{location}: gate[{position}] is out of order')
            last = max(last, position)
    for position in sorted(index for indexes in positions.values() for index in indexes):
        findings.append(f'{DECLARATION}: gate[{position}] is stale; no corresponding run step')
    return findings


def run_command(command, repo, ambient):
    with tempfile.TemporaryDirectory(prefix='covering-parity-') as scratch:
        script = Path(scratch, 'step.sh')
        script.write_bytes(command.run.encode('utf-8'))
        with subprocess.Popen(
            ['bash', '--noprofile', '--norc', '-eo', 'pipefail', str(script)],
            cwd=repo, env={**ambient, **command.env}, stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        ) as process, selectors.DefaultSelector() as streams:
            streams.register(process.stdout, selectors.EVENT_READ, sys.stdout.buffer)
            streams.register(process.stderr, selectors.EVENT_READ, sys.stderr.buffer)
            while streams.get_map():
                for stream, _ in streams.select():
                    data = os.read(stream.fd, 65536)
                    if data:
                        stream.data.write(data)
                        stream.data.flush()
                    else:
                        streams.unregister(stream.fileobj)
            return process.wait()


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
        commands, setup, exceptions = declaration(repo)
        if args.command == 'check':
            findings = check(repo, commands, setup, exceptions)
            for finding in findings:
                print(finding.replace('\n', r'\n').replace('\r', r'\r'), file=sys.stderr)
            return int(bool(findings))
        ambient = {name: value for name, value in os.environ.items() if name not in STARTUP_ENV}
        ambient['GATE_CLASS'] = GATE_CLASS
        for command in commands:
            status = run_command(command, repo, ambient)
            if status:
                return status if status > 0 else 128 - status
        return 0
    except Refusal as exc:
        print(exc, file=sys.stderr)
    except (OSError, RuntimeError):
        print('covering parity: cannot resolve the repository or start bash', file=sys.stderr)
    return 1


if __name__ == '__main__':
    sys.exit(main())
