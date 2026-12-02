import csv
import os
import re
import sys
import time
from datetime import datetime

import pandas as pd
import readchar
import requests

ROSTER_CSV = r'./roster.csv'
LOG_CSV = r'./reward_log.csv'
OUTPUT_CSV = r'./rewards.csv'
ENV_PATH = r'./.env'
BARCODE_REGEX = r'^(\d{4})/(\d{2})/(\d{2}) (\d{2}):(\d{2}):(\d{2}) (\d+)$'

OUTPUT_COLUMNS = ['Student', 'ID', 'SIS User ID', 'SIS Login ID', 'Section', 'Points']


def read_env():
    env = {}
    if not os.path.exists(ENV_PATH):
        return env
    with open(ENV_PATH) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith('#') or '=' not in line:
                continue
            key, _, value = line.partition('=')
            env[key.strip()] = value.strip().strip('"').strip("'")
    return env


def api_request(env, method, path, params=None, form=None):
    if path.startswith('http'):
        url = path
    else:
        url = env['CANVAS_BASE_URL'].rstrip('/') + '/api/v1' + path
    headers = {'Authorization': 'Bearer %s' % env['CANVAS_API_TOKEN']}
    resp = None
    try:
        resp = requests.request(method, url, headers=headers, params=params, data=form, timeout=30)
        resp.raise_for_status()
        return True, resp.json() if resp.content else None
    except requests.RequestException as e:
        return False, 'HTTP %s: %s' % (resp.status_code if resp is not None else '?', e)


def push_to_canvas(roster, force=False):
    env = read_env()
    for key in ('CANVAS_API_TOKEN', 'CANVAS_BASE_URL', 'CANVAS_COURSE_ID', 'CANVAS_ASSIGNMENT_NAME'):
        if not env.get(key):
            sys.exit('Error. %s is missing from %s.' % (key, ENV_PATH))

    assignment_name = env['CANVAS_ASSIGNMENT_NAME']
    course_id = env['CANVAS_COURSE_ID']
    ok, payload = api_request(env, 'GET', '/courses/%s/assignments' % course_id,
                              params={'per_page': 100, 'search_term': assignment_name})
    if not ok:
        sys.exit('Error. Failed to look up assignments (%s).' % payload)
    matches = [a for a in payload if a.get('name', '').strip().lower() == assignment_name.strip().lower()]
    if not matches:
        sys.exit('Error. No assignment named "%s" found.' % assignment_name)
    assignment_id = matches[0]['id']

    print('Pushing rewards to Canvas.')
    print('Course: %s' % course_id)
    print('Assignment: "%s" (id %d)' % (assignment_name, assignment_id))
    print('Students: %d' % len(roster))

    canvas_by_id = {}
    for sis_user_id, row in roster.items():
        if row['ID']:
            canvas_by_id[str(row['ID']).strip()] = (sis_user_id, row)

    print('Fetching current scores...')
    submissions = []
    page = 1
    while True:
        ok, payload = api_request(env, 'GET', '/courses/%s/assignments/%s/submissions'
                                  % (course_id, assignment_id),
                                  params={'student_ids[]': 'all', 'per_page': 100, 'page': page})
        if not ok:
            sys.exit('Error. Failed to fetch submissions (%s).' % payload)
        submissions.extend(payload)
        if len(payload) < 100:
            break
        page += 1
    current = {}
    for sub in submissions:
        current[str(sub['user_id'])] = sub.get('score')

    points = compute_points()
    grade_data = {}
    updated = []
    unchanged = 0
    blocked = []
    force_lowering = []
    missing = []
    skipped = []
    for canvas_id, (sis_user_id, row) in canvas_by_id.items():
        if canvas_id not in current:
            skipped.append(row['Student'])
            continue
        score = points.get(sis_user_id, 0)
        current_score = current.get(canvas_id)
        if force:
            if current_score is not None and score < current_score:
                force_lowering.append((row['Student'], current_score, score))
        elif current_score is not None and score < current_score:
            blocked.append((row['Student'], current_score, score))
            continue
        elif current_score is not None and score == current_score:
            unchanged += 1
            continue
        elif current_score is None:
            missing.append(row['Student'])
        grade_data[canvas_id] = score
        updated.append((row['Student'], score))

    for name, score in updated:
        print('Graded %s: %d' % (name, score))
    for name, current_score, score in blocked:
        print('Blocked (would lower) %s: has %s, would set %d' % (name, current_score, score))
    if missing:
        print('First-time grades for: %s' % '; '.join(missing[:5]))
    if skipped:
        print('Skipped %d not enrolled: %s' % (len(skipped), '; '.join(skipped[:10])))
    if force_lowering:
        print('WARNING: --force will LOWER grades for:')
        for name, current_score, score in force_lowering:
            print('  %s (has %s, would set %d)' % (name, current_score, score))

    if not grade_data:
        if blocked:
            print('WARNING: %d students were NOT updated (grades would decrease):'
                  % len(blocked))
            for name, current_score, score in blocked:
                print('  %s (has %s, would set %d)' % (name, current_score, score))
        print('Summary: 0 updated, %d unchanged, %d blocked, 0 failed.' % (unchanged, len(blocked)))
        return

    print('Submitting %d grade updates (%d unchanged, %d blocked).'
          % (len(grade_data), unchanged, len(blocked)))
    form = {'grade_data[%s][posted_grade]' % cid: score for cid, score in grade_data.items()}
    ok, payload = api_request(env, 'POST', '/courses/%s/assignments/%s/submissions/update_grades'
                              % (course_id, assignment_id), form=form)
    if not ok:
        sys.exit('Error. Failed to submit grade updates (%s).' % payload)
    progress_url = payload.get('url') if isinstance(payload, dict) else None
    if progress_url:
        start = time.time()
        while True:
            time.sleep(1)
            ok, status = api_request(env, 'GET', progress_url)
            if not ok:
                sys.exit('Error. Failed to check progress (%s).' % status)
            state = status.get('workflow_state') if isinstance(status, dict) else None
            if state == 'completed':
                print('Completed in %.0fs.' % (time.time() - start))
                break
            if state == 'failed':
                msg = status.get('message') if isinstance(status, dict) else None
                sys.exit('Error. Grade update job failed on Canvas: %s' % (msg or 'no message'))
    if blocked:
        print('WARNING: %d students were NOT updated (grades would decrease):'
              % len(blocked))
        for name, current_score, score in blocked:
            print('  %s (has %s, would set %d)' % (name, current_score, score))
    print('Summary: %d updated, %d unchanged, %d blocked, 0 failed.'
          % (len(updated), unchanged, len(blocked)))


def load_roster():
    for sep in ('\t', ','):
        df = pd.read_csv(ROSTER_CSV, sep=sep, dtype=str)
        if 'SIS User ID' in df.columns:
            break
    else:
        sys.exit("Error. Could not find 'SIS User ID' column in %s." % ROSTER_CSV)
    df = df.fillna('')
    for col in ['Student', 'ID', 'SIS User ID', 'SIS Login ID', 'Section']:
        if col not in df.columns:
            df[col] = ''
    df['SIS User ID'] = df['SIS User ID'].str.strip()
    return {row['SIS User ID']: row for _, row in df.iterrows() if row['SIS User ID']}


def log_reward(sis_user_id, dt):
    dt_str = dt.strftime('%Y-%m-%d %H:%M:%S')
    if os.path.exists(LOG_CSV) and os.path.getsize(LOG_CSV) > 0:
        log = pd.read_csv(LOG_CSV, dtype=str)
        if ((log['dt'] == dt_str) & (log['sis_user_id'] == sis_user_id)).any():
            return False
    write_header = not os.path.exists(LOG_CSV)
    with open(LOG_CSV, 'a', newline='') as f:
        writer = csv.writer(f)
        if write_header:
            writer.writerow(['dt', 'sis_user_id'])
        writer.writerow([dt_str, sis_user_id])
    return True


def compute_points():
    if not os.path.exists(LOG_CSV):
        return {}
    log = pd.read_csv(LOG_CSV, dtype=str)
    log = log.drop_duplicates(subset=['dt', 'sis_user_id'])
    return log['sis_user_id'].value_counts().to_dict()


def export_results(roster):
    points = compute_points()
    rows = []
    for user_id, row in roster.items():
        rows.append({
            'Student': row['Student'],
            'ID': row['ID'],
            'SIS User ID': user_id,
            'SIS Login ID': row['SIS Login ID'],
            'Section': row['Section'],
            'Points': points.get(user_id, 0),
        })
    pd.DataFrame(rows, columns=OUTPUT_COLUMNS).to_csv(OUTPUT_CSV, index=False)
    print('Results written to %s.' % OUTPUT_CSV)


def parse_barcode(barcode):
    match = re.search(BARCODE_REGEX, barcode)
    if not match:
        return None
    year = int(match.group(1))
    month = int(match.group(2))
    day = int(match.group(3))
    hr = int(match.group(4))
    minute = int(match.group(5))
    sec = int(match.group(6))
    try:
        dt = datetime(year, month, day, hour=hr, minute=minute, second=sec)
    except ValueError:
        return None
    sis_user_id = str(match.group(7))
    return dt, sis_user_id


def read_barcode():
    barcode = ''
    while True:
        char = readchar.readchar()
        if char == '\r':
            break
        if char == '\n':
            if barcode:
                break
            continue
        elif char == chr(27):
            return None
        barcode += char
    return barcode


def main():
    if len(sys.argv) > 1 and sys.argv[1] == 'canvas':
        force = len(sys.argv) > 2 and sys.argv[2] == '--force'
        push_to_canvas(load_roster(), force=force)
        sys.exit(0)

    print('Reading student roster from %s.' % ROSTER_CSV)
    print('Writing student rewards to %s.' % OUTPUT_CSV)
    roster = load_roster()
    added = 0
    duplicate = 0
    error = 0

    while True:
        print('Waiting for barcode scanner input. Press <ESC> to abort.')
        barcode = read_barcode()
        if barcode is None:
            export_results(roster)
            print('Summary: %d added, %d duplicate, %d error.' % (added, duplicate, error))
            sys.exit('Aborted.')

        parsed = parse_barcode(barcode)
        if not parsed:
            error += 1
            print('Invalid barcode output: %s' % barcode)
            continue

        dt, sis_user_id = parsed
        if sis_user_id not in roster:
            error += 1
            print('Unknown SIS User ID: %s' % sis_user_id)
            continue

        if log_reward(sis_user_id, dt):
            added += 1
            print('Added reward for %s.' % roster[sis_user_id]['Student'])
        else:
            duplicate += 1
            print('Duplicate scan for %s.' % roster[sis_user_id]['Student'])
        export_results(roster)


if __name__ == '__main__':
    main()