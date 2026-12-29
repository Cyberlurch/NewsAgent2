"""Frozen workflow plans; edition identity remains owned by delivery.py."""
from __future__ import annotations

import argparse
import calendar
import hashlib
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta, timezone
import json
import os
from pathlib import Path
from zoneinfo import ZoneInfo

from .run_context import path_for, email_mode
from .store_io import atomic_store, read_store
from .swedish_calendar import is_swedish_no_send_day, next_swedish_business_day, previous_swedish_business_day

STO = ZoneInfo('Europe/Stockholm')
POLICY = 'stockholm-calendar-v2'
CADENCES = ('daily', 'weekly', 'monthly', 'yearly')


def instant(raw):
    value = datetime.fromisoformat(raw.replace('Z', '+00:00'))
    if value.tzinfo is None:
        raise ValueError('edition_timestamp_requires_timezone')
    return value


def monthly_due(year, month):
    first = date(year, month, 1)
    friday = first + timedelta(days=(4-first.weekday()) % 7)
    return next_swedish_business_day(friday) if is_swedish_no_send_day(friday) else friday


def weekly_dates(day):
    monday = day - timedelta(days=day.weekday())
    friday = monday + timedelta(days=4)
    last = previous_swedish_business_day(friday + timedelta(days=1)) if is_swedish_no_send_day(friday) else friday
    return monday, friday, last


def planned_modes(key, day):
    if key == 'cyberlurch':
        modes = ['daily'] if day.weekday() < 5 else []
        if day.weekday() == 4: modes.append('weekly')
        if day.day == 1: modes.append('monthly')
        if day.month == 1 and day.day == 1: modes.append('yearly')
        return modes
    if is_swedish_no_send_day(day): return []
    modes = ['daily']
    if day == weekly_dates(day)[2]: modes.append('weekly')
    if day >= monthly_due(day.year, day.month):
        modes.append('monthly')  # Bounded to the immediately preceding month.
        if day.month == 1: modes.append('yearly')
    return modes


def entry_for(key, cadence, day, trigger, mode, month_override='', year_override=''):
    # Monthly/yearly manual defaults are retained; Weekly shares one identity.
    coverage = day
    if cadence == 'daily': start = end = day
    elif cadence == 'weekly':
        if key == 'cybermed':
            start, end, closing = weekly_dates(day)
            coverage = min(day,closing)
        else: start, end = day-timedelta(days=7), day
    elif cadence == 'monthly':
        previous = trigger == 'schedule'
        first = day.replace(day=1)
        start = date.fromisoformat(month_override+'-01') if month_override else (
            (first-timedelta(days=1)).replace(day=1) if previous else first)
        end = start.replace(day=calendar.monthrange(start.year,start.month)[1]); coverage = end
    else:
        year = int(year_override) if year_override else day.year-(trigger=='schedule')
        start, end = date(year,1,1), date(year,12,31); coverage = end
    purpose = 'production' if mode == 'real' else mode
    return dict(report_key=key, cadence=cadence, logical_date=day.isoformat(), period_start=start.isoformat(),
                period_end=end.isoformat(), coverage_end=coverage.isoformat(), calendar_policy=POLICY,
                edition_id=f'{key}:{cadence}:{start}:{end}:{purpose}')


def make_plan(key, *, created_at, job_started_at, trigger, request='scheduled', mode='none', logical_date='',
              month_override='', year_override='', run_id='local', schedule=''):
    if key not in {'cybermed','cyberlurch'} or trigger not in {'schedule','workflow_dispatch','manual'} or mode not in {'real','none','test'}:
        raise ValueError('edition_plan_configuration_invalid')
    created, job = instant(created_at), instant(job_started_at)
    if job < created: raise ValueError("edition_job_precedes_run_creation")
    day = date.fromisoformat(logical_date) if logical_date else created.astimezone(STO).date()
    if mode=='real' and day > created.astimezone(STO).date(): raise ValueError('edition_future_logical_date')
    slot = datetime.combine(day, time(5,40 if key=='cybermed' else 30), STO)
    source = 'explicit_logical_date' if logical_date else ('inferred_run_creation_date' if trigger=='schedule' else 'manual_run_creation_date')
    ambiguous_native = False
    if trigger=='schedule':
        minute = 40 if key=='cybermed' else 30
        legacy_cron, fallback_cron = f'{minute} 5 * * *', f'{minute} 8 * * *'
        if schedule and schedule not in {legacy_cron, fallback_cron}:
            raise ValueError('edition_schedule_unrecognized')
        if schedule == fallback_cron:
            slot = datetime.combine(day, time(8, minute), STO)
        if not logical_date and created < slot:
            # An explicitly identified native event before its local slot
            # has no trustworthy edition date. Audit it without sending.
            # Unidentified schedules retain the existing fail-closed behavior.
            if not schedule:
                raise ValueError('edition_slot_ambiguous_explicit_date_required')
            ambiguous_native = True
    if request != 'scheduled' and request != 'all' and request not in CADENCES:
        raise ValueError('edition_cadence_invalid')
    calendar_dispatch = trigger == 'workflow_dispatch' and request == 'scheduled'
    if calendar_dispatch and (not logical_date or day != created.astimezone(STO).date() or month_override or year_override):
        raise ValueError('edition_calendar_dispatch_requires_current_date')
    if calendar_dispatch:
        # Primary local timer. Keep the content reference and native cron slots separate.
        slot = datetime.combine(day, time(6, 50), STO)
    modes = planned_modes(key,day) if request=='scheduled' else list(CADENCES) if request=='all' else [request]
    entries = [] if ambiguous_native else [entry_for(key,cadence,day,'schedule' if calendar_dispatch else trigger,mode,month_override,year_override) for cadence in modes]
    plan = dict(schema_version=1, report_key=key, trigger=trigger, mode=mode, workflow_run_id=str(run_id),
                logical_date=day.isoformat(), slot_source=source, slot_certainty='explicit' if logical_date else 'inferred' if trigger=='schedule' else 'not_scheduled',
                expected_slot=slot.isoformat() if trigger=='schedule' or logical_date else None,
                run_created_at=created.isoformat(), job_started_at=job.isoformat(), entries=entries,
                already_finalized_editions=[],reason='ambiguous_native_schedule_no_op' if ambiguous_native else '' if entries else 'calendar_no_op')
    if calendar_dispatch:
        plan['calendar_dispatch'] = True
    return plan


def validate_plan(value):
    try:
        required = {'schema_version','report_key','trigger','mode','workflow_run_id','logical_date','slot_source','slot_certainty','expected_slot','run_created_at','job_started_at','entries','already_finalized_editions','reason'}
        if not required <= set(value) or set(value) - required - {'quarantined_editions','calendar_dispatch'}: return False
        if value['schema_version'] != 1 or value['report_key'] not in {'cybermed','cyberlurch'}: return False
        key, day = value['report_key'], date.fromisoformat(value['logical_date'])
        if value['mode'] not in {'real','none','test'} or value['trigger'] not in {'schedule','manual','workflow_dispatch'}: return False
        if value['slot_source'] not in {'explicit_logical_date','inferred_run_creation_date','manual_run_creation_date'}: return False
        if value['slot_certainty'] not in {'explicit','inferred','not_scheduled'}: return False
        if not (value['workflow_run_id']=='local' or str(value['workflow_run_id']).isdigit()): return False
        for field in ('run_created_at','job_started_at'): instant(value[field])
        if value['expected_slot']: instant(value['expected_slot'])
        calendar_dispatch = value.get('calendar_dispatch') is True
        if 'calendar_dispatch' in value and (not calendar_dispatch or value['trigger'] != 'workflow_dispatch'
                or value['slot_source'] != 'explicit_logical_date' or value['slot_certainty'] != 'explicit'
                or day != instant(value['run_created_at']).astimezone(STO).date()): return False
        if not isinstance(value['entries'],list) or len(value['entries'])>4: return False
        seen = set()
        for entry in value['entries']:
            if set(entry) != {'report_key','cadence','logical_date','period_start','period_end','coverage_end','calendar_policy','edition_id'}: return False
            cadence = entry['cadence']; start,end,coverage=(date.fromisoformat(entry[k]) for k in ('period_start','period_end','coverage_end'))
            if cadence not in CADENCES or cadence in seen or entry['report_key']!=key or entry['logical_date']!=day.isoformat(): return False
            seen.add(cadence)
            if start>end or not start<=coverage<=end or entry['calendar_policy']!=POLICY: return False
            purpose='production' if value['mode']=='real' else value['mode']
            if entry['edition_id']!=f'{key}:{cadence}:{start}:{end}:{purpose}': return False
            rebuilt=entry_for(key,cadence,day,value['trigger'],value['mode'],start.isoformat()[:7] if cadence=='monthly' else '',str(start.year) if cadence=='yearly' else '')
            if entry != rebuilt: return False
            if calendar_dispatch and (cadence not in planned_modes(key,day) or entry != entry_for(key,cadence,day,'schedule',value['mode'])): return False
        if not isinstance(value['already_finalized_editions'],list) or any(not isinstance(v,str) or not v.startswith(key+':') for v in value['already_finalized_editions']): return False
        if 'quarantined_editions' in value:
            from .legacy_transition import FRESH_START, active
            if not isinstance(value['quarantined_editions'], list) or len(value['quarantined_editions']) > 2:
                return False
            quarantined_ids = set()
            for row in value['quarantined_editions']:
                if (not isinstance(row, dict) or not isinstance(row.get('edition_id'), str)
                    or not active() or key != 'cybermed' or value['mode'] != 'real' or (value['trigger'] != 'schedule' and not calendar_dispatch)
                    or set(row) != {'edition_id', 'category', 'automatic_resend'}
                    or row['category'] != 'legacy_delivery_history_unknown' or row['automatic_resend'] is not False):
                    return False
                parts = row['edition_id'].split(':')
                if (len(parts) != 5 or parts[0] != key or parts[1] not in {'monthly', 'yearly'}
                    or parts[4] != 'production' or not date.fromisoformat(parts[2]) <= date.fromisoformat(parts[3])
                    or parts[3] >= FRESH_START or row['edition_id'] in [e['edition_id'] for e in value['entries']]):
                    return False
                if (row['edition_id'] in quarantined_ids or row['edition_id'] !=
                    entry_for(key, parts[1], day, 'schedule', 'real')['edition_id']):
                    return False
                quarantined_ids.add(row['edition_id'])
        if value['reason'] == 'ambiguous_native_schedule_no_op':
            created = instant(value['run_created_at'])
            minute = 40 if key == 'cybermed' else 30
            if not isinstance(value['expected_slot'], str): return False
            slot = instant(value['expected_slot'])
            return (value['trigger'] == 'schedule' and not calendar_dispatch
                and value['slot_source'] == 'inferred_run_creation_date'
                and value['slot_certainty'] == 'inferred'
                and day == created.astimezone(STO).date()
                and slot in {datetime.combine(day, time(hour, minute), STO) for hour in (5, 8)}
                and created < slot and instant(value['job_started_at']) >= created
                and not value['entries'] and not value['already_finalized_editions']
                and 'quarantined_editions' not in value)
        return value['reason'] in {'','calendar_no_op','already_finalized_no_op'}
    except (KeyError,TypeError,ValueError): return False


def load_plan(path=None):
    location=path or os.getenv('NEWSAGENT_PLAN_PATH')
    if not location: return None
    plan=read_store(Path(location),{},kind='edition_plan',validate=validate_plan)
    if plan['mode'] != email_mode() or plan['workflow_run_id'] != os.getenv('GITHUB_RUN_ID','local'):
        raise RuntimeError('edition_plan_execution_binding_mismatch')
    return plan


def planned_entry(key,cadence):
    plan=load_plan()
    if plan is None: return None
    if plan['report_key']!=key: raise RuntimeError('edition_plan_newsletter_mismatch')
    matches=[e for e in plan['entries'] if e['cadence']==cadence]
    if len(matches)!=1: raise RuntimeError('edition_not_planned')
    return matches[0]


@contextmanager
def bind_entry(key,cadence):
    entry=planned_entry(key,cadence)
    if entry is None and os.getenv('NEWSAGENT_LOGICAL_DATE'):
        raise RuntimeError('logical_date_requires_validated_plan')
    changes={}
    if entry:
        changes={'NEWSAGENT_LOGICAL_DATE':entry['logical_date'], 'DELIVERY_PERIOD_START':entry['period_start'], 'DELIVERY_PERIOD_END':entry['period_end']}
        if cadence=='monthly': changes['ROLLUP_MONTH_OVERRIDE']=entry['period_start'][:7]
        if cadence=='yearly': changes['YEAR_IN_REVIEW_YEAR']=entry['period_start'][:4]
        if key=='cybermed' and cadence=='weekly':
            changes.update(CYBERMED_WEEKLY_PERIOD_START=entry['period_start'],CYBERMED_WEEKLY_PERIOD_END=entry['period_end'],CYBERMED_WEEKLY_COVERAGE_END=entry['coverage_end'])
        for name in ('DELIVERY_PERIOD_START','DELIVERY_PERIOD_END'):
            if os.getenv(name) and os.environ[name]!=changes[name]: raise RuntimeError('edition_period_override_conflict')
    old={name:os.environ.get(name) for name in changes}
    os.environ.update(changes)
    try: yield entry
    finally:
        for name,value in old.items():
            if value is None: os.environ.pop(name,None)
            else: os.environ[name]=value


def required_daily_dates(start,end,*,policy=POLICY):
    result=[];cursor=date.fromisoformat(start);last=date.fromisoformat(end)
    while cursor<=last:
        if not (is_swedish_no_send_day(cursor) if policy==POLICY else cursor.weekday()>=5): result.append(cursor.isoformat())
        cursor+=timedelta(days=1)
    return result


def automatic_calendar():
    plan = load_plan() or {}
    return (os.getenv('GITHUB_EVENT_NAME') == 'schedule' or plan.get('trigger') == 'schedule'
            or plan.get('calendar_dispatch') is True)


def require_december_closing_week(month, coverage):
    """Wait for the final scheduled December Daily dates to reach Weekly."""
    if not month.endswith('-12') or not automatic_calendar():
        return
    last = date.fromisoformat(month + '-31')
    monday = last - timedelta(days=last.weekday())
    required = required_daily_dates(monday.isoformat(), last.isoformat())
    if not set(required).issubset(coverage['observed']):
        raise RuntimeError('edition_monthly_december_closing_week_not_ready')


def require_cybermed_december(months, year, *, weekly_rows=(), daily_rows=()):
    """Keep automatic annual delivery pending until its closing Monthly exists.

    The workflow attempts every planned edition even if Monthly failed. Earlier
    coverage gaps remain eligible for a partial review, as do manual requests.
    """
    if not automatic_calendar():
        return
    december = [row for row in months if row.get('month') == f'{year}-12']
    if len(december) != 1:
        raise RuntimeError('edition_yearly_december_rollup_not_ready')
    row = december[0]
    from .clinical_editorial import is_study_plan
    from .paper_delivery import is_source_notice
    items = row.get('cybermed_items') or row.get('top_items') or []
    if not any(isinstance(item, dict) and str(item.get('title') or '').strip()
               and str(item.get('source_type') or item.get('source') or '').strip().lower() not in {'foamed', 'commentary'}
               and item.get('source_role') != 'commentary' and not is_source_notice(item) and not is_study_plan(item)
               for item in items):
        raise RuntimeError('edition_yearly_december_rollup_not_ready')
    if 'source_weekly_digest_ids' in row:
        from .history_coverage import monthly_coverage
        coverage = monthly_coverage(row, weekly_rows, daily_rows, required_policy=POLICY)
        require_december_closing_week(row['month'], coverage)
    elif 'history_coverage' in row:
        require_december_closing_week(row['month'], row['history_coverage'])


def check_ready(entry):
    """Read-only readiness: closed periods, available evidence, valid references.

    Missing historical editions support an explicitly partial review. They do
    not license a retry or turn old generation markers into SMTP receipts.
    """
    if not entry or entry['cadence'] == 'daily':
        return
    from .aggregate_policy import require_review_period, require_review_sources, require_year_closed
    require_review_period(entry['report_key'], entry['cadence'], entry['period_end'], entry['logical_date'])
    if entry['report_key'] != 'cybermed':
        return
    from .cybermed_digest_store import prepare_cybermed_monthly_source_digests
    from .history_coverage import load_inputs, weekly_coverage, monthly_coverage, yearly_coverage
    cadence = entry['cadence']
    daily, weekly, months = load_inputs('cybermed')
    if cadence == 'weekly':
        if entry['coverage_end'] != weekly_dates(date.fromisoformat(entry['period_start']))[2].isoformat():
            raise RuntimeError('edition_weekly_not_closed_preview_only')
        from .delivery import load_journal
        for previous in load_journal(path_for('DELIVERY_JOURNAL_PATH'))['editions'].values():
            if (previous['report_key'] == 'cybermed' and previous['cadence'] == 'weekly'
                and previous['edition_id'].endswith(':production') and previous['edition_id'] != entry['edition_id']
                and previous['period_start'] <= entry['period_end'] and previous['period_end'] >= entry['period_start']):
                raise RuntimeError('edition_other_week_identity_requires_review')
        rows = [r for r in daily if entry['period_start'] <= r.get('run_date', '') <= entry['coverage_end']]
        if not rows:
            raise RuntimeError('edition_weekly_daily_coverage_incomplete')
        if any(not r.get('digest_id') for r in rows):
            raise RuntimeError('edition_weekly_daily_record_invalid')
        for row in weekly:
            if row['period_start'] == entry['period_start'] and row['period_end'] != entry['period_end']:
                raise RuntimeError('edition_legacy_shifted_week_requires_review')
        coverage = weekly_coverage({**entry, 'source_daily_digest_ids': [r['digest_id'] for r in rows]}, daily)
        available = len(rows)
    elif cadence == 'monthly':
        selected, diagnostic = prepare_cybermed_monthly_source_digests({'digests': weekly}, entry['period_start'][:7])
        if diagnostic['unsafe_boundary_items']:
            raise RuntimeError('edition_monthly_unsafe_boundary_sources')
        coverage = monthly_coverage({'month': entry['period_start'][:7], 'calendar_policy': entry['calendar_policy'],
            'source_weekly_digest_ids': [r['digest_id'] for r in selected]}, weekly, daily)
        require_december_closing_week(entry['period_start'][:7], coverage)
        available = len(selected)
    else:
        coverage = yearly_coverage('cybermed', int(entry['period_start'][:4]), months,
            weekly_rows=weekly, daily_rows=daily,
            as_of=datetime.combine(date.fromisoformat(entry['logical_date']), time(5, 40), STO))
        require_year_closed(coverage)
        require_cybermed_december(months, entry['period_start'][:4], weekly_rows=weekly, daily_rows=daily)
        available = len([r for r in months if r.get('month', '').startswith(entry['period_start'][:4]+'-')])
    require_review_sources(coverage, available=available, category='edition_'+cadence+'_history_coverage')


def plan_proof(edition_ids):
    """Bind metadata-only run evidence to the entire actual frozen plan."""
    return hashlib.sha256(json.dumps(sorted(edition_ids), separators=(',', ':')).encode()).hexdigest()


def github_created_at():
    import requests
    from .github_readonly import GitHubReader, GitHubReadError
    try:
        repository=os.environ['GITHUB_REPOSITORY'];run_id=os.environ['GITHUB_RUN_ID']
        if repository.count('/')!=1 or not run_id.isdigit(): raise ValueError()
        def valid_metadata(value):
            try:
                return isinstance(value,dict) and isinstance(value.get('created_at'),str) and bool(instant(value['created_at']))
            except (ValueError,TypeError):
                return False
        reader=GitHubReader(requests, repository, headers={
            'Authorization':'Bearer '+os.environ['GITHUB_TOKEN'], 'Accept':'application/vnd.github+json'})
        value=reader.json('/actions/runs/'+run_id, 'run_created_at', validate=valid_metadata)
        created=instant(value['created_at']).isoformat()
        if reader.diagnostics[-1]['attempts'] > 1:
            print(json.dumps({'github_read':reader.diagnostics[-1]},sort_keys=True))
        return created
    except GitHubReadError as exc:
        print(json.dumps({'github_read':exc.diagnostic},sort_keys=True))
        raise RuntimeError('edition_run_metadata_unavailable') from None
    except Exception:
        raise RuntimeError('edition_run_metadata_unavailable') from None


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report-key',choices=['cybermed','cyberlurch'],required=True)
    parser.add_argument('--maintenance', action='store_true', help='Bind a no-send recovery plan, not a scheduled edition')
    parser.add_argument('--created-at')
    parser.add_argument('--job-started-at',default=os.getenv('NEWSAGENT_JOB_STARTED_AT'))
    parser.add_argument('--logical-date',default=os.getenv('NEWSAGENT_REQUESTED_DATE',''))
    parser.add_argument('--output',default=os.getenv('NEWSAGENT_PLAN_PATH','out/plan_metadata.json'))
    args=parser.parse_args()
    from .run_timing import write_plan_failure
    try:
        if args.maintenance and os.getenv('SEND_EMAIL') != '0':
            raise ValueError('edition_maintenance_send_must_be_disabled')
        trigger='manual' if args.maintenance else os.getenv('GITHUB_EVENT_NAME','manual')
        now=datetime.now(timezone.utc).isoformat()
        created=args.created_at or (github_created_at() if os.getenv('GITHUB_RUN_ID') else now)
        plan=make_plan(args.report_key,created_at=created,job_started_at=args.job_started_at or now,trigger=trigger,
            request='scheduled' if trigger=='schedule' else os.getenv('REPORT_MODE','daily'),mode=os.getenv('EMAIL_MODE','none'),
            logical_date=args.logical_date,month_override=os.getenv('ROLLUP_MONTH_OVERRIDE',''),year_override=os.getenv('YEAR_IN_REVIEW_YEAR',''),
            run_id=os.getenv('GITHUB_RUN_ID','local'),schedule=os.getenv('NEWSAGENT_TRIGGER_SCHEDULE',''))
        # Already finalized scheduled editions need no model/SMTP retry. Journal
        # read is strict, and sending still rechecks under the writer lock.
        if (trigger=='schedule' or plan.get('calendar_dispatch')) and plan['mode']=='real' and plan['reason']!='ambiguous_native_schedule_no_op':
            from .delivery import clinical_skip, load_journal
            journal=load_journal(path_for('DELIVERY_JOURNAL_PATH'))
            completed=[e for e in plan['entries'] if
                clinical_skip(journal['editions'].get(e['edition_id'], {})) or
                (journal['editions'].get(e['edition_id'],{}).get('status')=='accepted_by_smtp' and
                 journal['editions'][e['edition_id']].get('state_persisted'))]
            plan['already_finalized_editions']=[e['edition_id'] for e in completed]
            plan['entries']=[e for e in plan['entries'] if e not in completed]
            # The finite pre-journal archive remains unknown, never successful.
            # Stop retry-planning that archive every day alongside new service.
            # Explicit historical manual requests retain their delivery guard.
            from .legacy_transition import active, FRESH_START, _no_handoff_receipt
            retired = [e for e in plan['entries'] if active() and args.report_key == 'cybermed'
                and e['cadence'] in {'monthly', 'yearly'} and e['period_end'] < FRESH_START
                and _no_handoff_receipt(journal['editions'].get(e['edition_id']))]
            if retired:
                plan['quarantined_editions'] = [{'edition_id': e['edition_id'],
                    'category': 'legacy_delivery_history_unknown', 'automatic_resend': False} for e in retired]
                plan['entries'] = [e for e in plan['entries'] if e not in retired]
            if not plan['entries']: plan['reason']='already_finalized_no_op' if completed else 'calendar_no_op'
        atomic_store(Path(args.output),plan,kind='edition_plan',validate=validate_plan)
        modes=' '.join(e['cadence'] for e in plan['entries'])
        outputs={'modes':modes,'run_modes':modes,'skip':str(not bool(modes)).lower(),'run_skip':str(not bool(modes)).lower(),
                 'run_which_report':args.report_key, 'plan_proof':plan_proof(e['edition_id'] for e in plan['entries'])}
        if os.getenv('GITHUB_OUTPUT'):
            with open(os.environ['GITHUB_OUTPUT'],'a') as file:
                for k,v in outputs.items(): file.write(f'{k}={v}\n')
        print(json.dumps({'report_key':args.report_key,'modes':modes,'reason':plan['reason'],'slot_source':plan['slot_source']}))
    except Exception as exc:
        known={'edition_slot_ambiguous_explicit_date_required','edition_schedule_unrecognized','edition_run_metadata_unavailable','edition_cadence_invalid','edition_job_precedes_run_creation','edition_future_logical_date','edition_calendar_dispatch_requires_current_date'}
        category=str(exc) if str(exc) in known else 'edition_plan_invalid'
        write_plan_failure(args.report_key,category)
        raise RuntimeError(category+'; inspect plan metadata and supply an explicit logical_date for reviewed manual recovery') from None


if __name__=='__main__': main()
