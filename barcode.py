import csv
import os
import re
import sys
from datetime import datetime

import pandas as pd
import readchar

ROSTER_CSV = r'./roster.csv'
LOG_CSV = r'./reward_log.csv'
OUTPUT_CSV = r'./rewards.csv'
BARCODE_REGEX = r'^(\d{4})/(\d{2})/(\d{2}) (\d{2}):(\d{2}):(\d{2}) (\d+)$'

OUTPUT_COLUMNS = ['Student', 'ID', 'SIS User ID', 'SIS Login ID', 'Section', 'Points']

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
    dt = datetime(year, month, day, hour=hr, minute=minute, second=sec)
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