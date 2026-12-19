import json

from . import luzern_pilot_silver as pilot


def main():
    pilot.LEDGER = pilot.WORK / 'luzern_extended_s3_ledger.json'
    pilot.START, pilot.END = 8 * 3600, 10 * 3600
    budget = pilot.PilotBudget()
    client = pilot.new_client(budget)
    hours = ('07', '08')
    items, checkpoints = [], []
    for hour in hours:
        pilot.HOUR = hour
        pilot.AUDIT = f'audit/gtfs_rt_batch/ingest_date={pilot.DATE}/hour={hour}/'
        pilot.RUN_PREFIX = f'history-20261125-{hour}-'
        print(f'Resolving only the approved UTC {hour} batch', flush=True)
        hour_items, checkpoint = pilot.published_history(client, budget)
        items.extend(hour_items)
        checkpoints.append(checkpoint)
    rows = pilot.extract(client, budget, items, 'luzern_extended_silver')
    report = {'scope_date': pilot.DATE, 'scope_hours_utc': hours, 'checkpoints': checkpoints,
              'parquet_objects': len(items), 's3_budget_used': budget.counts, 'prediction_history_rows': rows,
              'full_object_bytes': sum(i['Size'] for i in items)}
    (pilot.WORK / 'luzern_extended_silver_report.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
    print(json.dumps(report), flush=True)


if __name__ == '__main__':
    main()
