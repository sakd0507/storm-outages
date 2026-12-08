"""Reported measurements, transcribed from the team's final results PDF, pp. 7–8.
Keep workload and timing boundaries explicit. No extrapolated measurements.
"""
import pandas as pd

SOURCE = 'Storm-Driven Power Outages Phases 3–5 Result.pdf, pages 7–8 (team-reported measurements)'


def scale_out():
    rows = [
        ('Phase 2 · Bronze to Silver', 2, 1392.0, 'Whole job', '2014–2022'),
        ('Phase 2 · Bronze to Silver', 4, 804.0, 'Whole job', '2014–2022'),
        ('Phase 2 · Bronze to Silver', 6, 636.0, 'Whole job', '2014–2022'),
        ('Phase 3 · Outage events', 2, 415.6, 'Main step', '165M readings'),
        ('Phase 3 · Outage events', 3, 306.1, 'Main step', '165M readings'),
        ('Phase 3 · Storm pairing', 2, 78.9, 'Main step', '235,073 pairs'),
        ('Phase 3 · Storm pairing', 3, 67.4, 'Main step', '235,073 pairs'),
        ('Task A · Large-outage GBT', 2, 116.0, 'Model fit only', '160,228 training rows'),
        ('Task A · Large-outage GBT', 3, 115.3, 'Model fit only', '160,228 training rows'),
        ('Task B · Recovery GBT', 2, 58.9, 'Model fit only', '33,891 training rows'),
        ('Task B · Recovery GBT', 3, 50.8, 'Model fit only', '33,891 training rows'),
    ]
    frame = pd.DataFrame(rows, columns=['Workload', 'Workers', 'Seconds', 'Timing boundary', 'Data'])
    frame['Speedup'] = frame.groupby('Workload').Seconds.transform('first') / frame.Seconds
    frame['Efficiency'] = frame.Speedup / (frame.Workers / 2)
    return frame


def etl_scale_up():
    return pd.DataFrame({
        'Years': ['2014', '2014–2016', '2014–2019', '2014–2022'],
        'Million readings': [1.7, 27.9, 88.9, 165.0],
        'Outage events · main step (s)': [26.9, 113.8, 273.4, 415.6],
        'Storm pairing · main step (s)': [55.9, 60.9, 67.9, 78.9],
        'Storm–county pairs': [3144, 57696, 147828, 235073],
    })


def model_scale_up():
    return pd.DataFrame([
        ('Task A · Large-outage GBT', 25, 40183, 89.6, .340, None),
        ('Task A · Large-outage GBT', 50, 80287, 100.4, .360, None),
        ('Task A · Large-outage GBT', 100, 160228, 116.0, .370, None),
        ('Task B · Recovery GBT', 25, 8606, 52.0, None, 7.95),
        ('Task B · Recovery GBT', 50, 17085, 54.3, None, 7.73),
        ('Task B · Recovery GBT', 100, 33891, 58.9, None, 7.80),
    ], columns=['Workload', 'Training share (%)', 'Training rows', 'Fit seconds', 'Test PR-AUC', 'Test MAE (hours)'])
