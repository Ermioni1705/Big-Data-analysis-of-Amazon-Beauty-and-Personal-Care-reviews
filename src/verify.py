"""Read-only integrity verification for the existing pilot/full storage layout."""
import gzip
import hashlib
import json
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from .common import paths, write_json

CHUNK = 4 * 1024 * 1024
KINDS = ('reviews', 'meta')


def _now():
    return datetime.now(timezone.utc).isoformat()


def _progress(stage, done, total, started):
    speed = done / max(time.monotonic() - started, 0.001)
    event = dict(stage=stage, done=done, total=total, speed=speed,
                 eta=(total-done)/speed if speed and total >= done else None)
    print('PROGRESS ' + json.dumps(event, ensure_ascii=False), flush=True)


def _digest(stream, stage, total):
    h = hashlib.sha256()
    done = 0
    started = last = time.monotonic()
    _progress(stage, 0, total, started)
    while True:
        block = stream.read(CHUNK)
        if not block:
            break
        h.update(block)
        done += len(block)
        if time.monotonic()-last >= 1:
            _progress(stage, done, total, started)
            last = time.monotonic()
    _progress(stage, done, total, started)
    return h.hexdigest(), done


def _scan(files, kind, expected):
    h = hashlib.sha256()
    rows = invalid = done = 0
    examples = []
    started = last = time.monotonic()
    stage = 'verify JSONL ' + kind
    _progress(stage, 0, expected, started)
    for path in files:
        with path.open('rb') as stream:
            for index, line in enumerate(stream, 1):
                h.update(line)
                rows += 1
                done += len(line)
                try:
                    def reject_constant(value):
                        raise ValueError(value)
                    obj = json.loads(line.decode('utf-8'), parse_constant=reject_constant)
                    if not isinstance(obj, dict):
                        raise ValueError('JSON object required')
                except (ValueError, UnicodeError):
                    invalid += 1
                    if len(examples) < 5:
                        examples.append(f'{path.name}:{index}')
                if rows % 8192 == 0 and time.monotonic()-last >= 1:
                    _progress(stage, done, expected, started)
                    last = time.monotonic()
    _progress(stage, done, expected, started)
    return dict(rows=rows, invalid_json_rows=invalid, invalid_examples=examples,
                bytes=done, sha256=h.hexdigest())


def run(mode, deep=False):
    if mode not in ('pilot', 'full'):
        raise ValueError('verify доступен только для pilot и full')
    data, result = paths(mode)
    raw = data / 'raw'
    manifest_path = data / 'data_manifest.json'
    started = time.perf_counter()
    report = dict(mode=mode, deep=bool(deep), status='failed', started_utc=_now(),
                  manifest_sha256=None, archives_checked=0, files_checked=0,
                  missing_files=0, checksum_mismatches=0, size_mismatches=0,
                  invalid_json_rows=0 if deep else None, errors=[], datasets=[])
    errors = report['errors']

    def error(message, counter=None):
        errors.append(message)
        if counter:
            report[counter] += 1

    def required_file(path):
        if not path.is_file():
            error(f'Отсутствует файл: {path.relative_to(data)}', 'missing_files')
            return False
        return True

    def compare_size(label, actual, expected):
        if actual != expected:
            error(f'{label}: размер {actual}, ожидается {expected}', 'size_mismatches')

    try:
        if not required_file(manifest_path):
            raise ValueError('Манифест не найден')
        content = manifest_path.read_bytes()
        report['manifest_sha256'] = hashlib.sha256(content).hexdigest()
        manifest = json.loads(content)
        if manifest['mode'] != mode or manifest.get('synthetic') is not False:
            raise ValueError('Режим или происхождение данных не соответствует манифесту')
        entries = manifest['files']
        if not isinstance(entries, list) or sorted(x['kind'] for x in entries) != sorted(KINDS):
            raise ValueError('Манифест должен содержать ровно reviews и meta')
        for entry in entries:
            kind = entry['kind']
            size_key = 'archive_bytes' if mode == 'full' else 'bytes'
            expected = entry[size_key]
            expected_hash = entry['sha256']
            if type(expected) is not int or expected <= 0 or not isinstance(expected_hash, str) or not re.fullmatch(r'[0-9a-fA-F]{64}', expected_hash):
                raise ValueError(f'{kind}: некорректный размер или SHA-256')
            expected_raw = entry['unpacked_bytes'] if mode == 'full' else expected
            if type(expected_raw) is not int or expected_raw <= 0:
                raise ValueError(f'{kind}: некорректный размер JSONL')
            item = dict(kind=kind, expected_bytes=expected, expected_sha256=expected_hash,
                        actual_sha256=None, actual_bytes=None, fragments=0, unpacked_bytes=None,
                        rows=None, invalid_json_rows=None, archive_matches_jsonl=None, status='failed')
            report['datasets'].append(item)
            before = len(errors)
            try:
                path = raw / (kind + ('.jsonl.gz' if mode == 'full' else '.jsonl'))
                exists = required_file(path)
                if exists:
                    actual = path.stat().st_size
                    item['actual_bytes'] = actual
                    compare_size(kind, actual, expected)
                    with path.open('rb') as stream:
                        digest, _ = _digest(stream, 'verify SHA-256 ' + kind, actual)
                    item['actual_sha256'] = digest
                    report['files_checked'] += 1
                    if mode == 'full':
                        report['archives_checked'] += 1
                    if digest.lower() != expected_hash.lower():
                        error(f'{kind}: SHA-256 не совпадает', 'checksum_mismatches')
                shards = []
                if mode == 'full':
                    folder = raw / kind
                    if not folder.is_dir():
                        error(f'Отсутствует каталог raw/{kind}', 'missing_files')
                    else:
                        shards = sorted(p for p in folder.glob('*.jsonl') if p.is_file())
                        if not shards:
                            error(f'{kind}: нет фрагментов JSONL', 'missing_files')
                        for i, shard in enumerate(shards):
                            if shard.name != f'part-{i:06d}.jsonl':
                                error(f'{kind}: нарушена последовательность имен фрагментов')
                                break
                        if any(p.stat().st_size == 0 for p in shards):
                            error(f'{kind}: пустой фрагмент')
                elif exists:
                    shards = [path]
                item['fragments'] = len(shards)
                if shards:
                    item['unpacked_bytes'] = sum(p.stat().st_size for p in shards)
                    compare_size(kind + ' JSONL', item['unpacked_bytes'], expected_raw)
                    if deep:
                        scan = _scan(shards, kind, expected_raw)
                        item.update(rows=scan['rows'], invalid_json_rows=scan['invalid_json_rows'],
                                    invalid_examples=scan['invalid_examples'], jsonl_sha256=scan['sha256'])
                        report['invalid_json_rows'] += scan['invalid_json_rows']
                        if scan['invalid_json_rows']:
                            error(f"{kind}: некорректных JSONL-записей {scan['invalid_json_rows']}")
                        if mode == 'full' and exists:
                            # Old manifests have no shard hashes; compare the entire byte stream
                            # against the verified gzip source, including CRC on full read.
                            with gzip.open(path, 'rb') as stream:
                                source_hash, source_size = _digest(stream, 'verify GZip ' + kind, expected_raw)
                            item['archive_matches_jsonl'] = (source_hash == scan['sha256'] and source_size == scan['bytes'])
                            if not item['archive_matches_jsonl']:
                                error(f'{kind}: содержимое фрагментов отличается от архива', 'checksum_mismatches')
                        elif mode == 'pilot' and exists and scan['sha256'].lower() != expected_hash.lower():
                            error(f'{kind}: содержимое изменилось при проверке', 'checksum_mismatches')
                item['status'] = 'ok' if len(errors) == before else 'failed'
            except (OSError, EOFError, ValueError) as exc:
                error(f'{kind}: {type(exc).__name__}: {exc}')
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        error(f'Манифест: {type(exc).__name__}: {exc}')
    report['status'] = 'failed' if errors else 'ok'
    report['finished_utc'] = _now()
    report['seconds'] = round(time.perf_counter()-started, 4)
    output = result / 'verification.json'
    write_json(output, report)
    print(f"verify {report['status']}: {report['seconds']} с; {output}", flush=True)
    for message in errors:
        print(message, flush=True)
    if errors:
        raise RuntimeError('Проверка целостности не пройдена. См. verification.json')
    return report
