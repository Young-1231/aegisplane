#!/usr/bin/env python3
"""Rebuild the remote-run summary exclusively from the preserved raw.jsonl."""
import hashlib
import json
from pathlib import Path
import statistics

root = Path(__file__).resolve().parent
raw = (root / 'raw.jsonl').read_bytes()
rows = [json.loads(line) for line in raw.splitlines()]


def group(samples):
    return {
        'total': len(samples), 'passed': sum(r['ok'] for r in samples),
        'errors': [{'raw_line': rows.index(r) + 1, 'error': r['error']} for r in samples if not r['ok']],
        'successful_sample_timings_ms': {
            key: {'n': len(values), 'median': statistics.median(values), 'min': min(values), 'max': max(values)}
            for key in ('create_repo_ms', 'exec_ms', 'suspend_ms', 'resume_ms', 'diff_ms', 'destroy_ms')
            if (values := [r[key] for r in samples if r['ok'] and key in r])
        },
        'raw_lines': [rows.index(r) + 1 for r in samples],
    }


turns = [r for r in rows if r['type'] == 'bench2_turn']
summary = {
    'scope': 'Remote client through localhost:18080/18082 forwarding. This file describes raw.jsonl only.',
    'raw_sha256': hashlib.sha256(raw).hexdigest(), 'raw_record_count': len(rows),
    'first_record_utc': rows[0]['utc'], 'last_record_utc': rows[-1]['utc'],
    'concurrency': {str(c): group([r for r in rows if r['type'] == 'bench1_cycle' and r['concurrency'] == c]) for c in (1, 4, 6)},
    'soak_remote_forward': group([r for r in rows if r['type'] == 'bench3_soak']),
    'inference_turns': turns,
    'inference_limit': 'Different prompt lengths and no cache counters or cache-disabled control. No prefix-cache speedup is established.',
    'burst': [r for r in rows if r['type'] == 'bench2_burst'],
    'telemetry': [r for r in rows if r['type'] == 'ecs_snapshot'],
    'unverified_local_report': 'ecs-local-summary-only.json contains a separate reported 20/20 with 5-second GC. Its raw records, script and timeline are unavailable.',
}
(root / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
