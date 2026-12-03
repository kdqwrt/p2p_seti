import argparse
import csv
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt


def read_csv(path):
    with path.open(encoding='utf-8-sig', newline='') as stream:
        return [r for r in csv.DictReader(stream) if r['group'] == 'original_suite']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--analysis-id', required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parent / 'results' / 'sprint6_analysis' / args.analysis_id
    rows = read_csv(root / 'topology_comparison.csv')
    stats = read_csv(root / 'metrics_statistics.csv')
    order = ['star', 'ring', 'tree', 'multi-seed']
    by_topology = {r['topology']: r for r in rows}
    if set(by_topology) != set(order) or any(int(r['passed_runs']) != int(r['runs']) or int(r['runs']) < 5 for r in rows):
        raise ValueError('Expected four complete successful topology series')
    output = root / 'plots'
    output.mkdir(exist_ok=True)
    specs = [
        ('cold_convergence', 'Холодная сходимость', 'Время, с', 0.001),
        ('lookup_duration', 'Длительность DHT lookup', 'Время, мс', 1),
        ('rpc_count', 'Количество FIND_NODE RPC на поиск', 'Число RPC', 1),
        ('routing_contacts', 'Контакты в таблицах маршрутизации', 'Количество контактов', 1),
        ('incomplete_routing', 'Узлы с неполной таблицей', 'Доля, %', 1),
    ]
    for metric, title, ylabel, scale in specs:
        data = {r['topology']: r for r in stats if r['metric'] == metric and r['scenario'] == 'multihop'}
        means = [float(data[t]['mean']) * scale for t in order]
        lows = [float(data[t]['min']) * scale for t in order]
        highs = [float(data[t]['max']) * scale for t in order]
        fig, ax = plt.subplots(figsize=(8, 4.8))
        bars = ax.bar(order, means, yerr=[[m-l for m,l in zip(means,lows)], [h-m for m,h in zip(means,highs)]], capsize=5)
        ax.bar_label(bars, fmt='%.2f', padding=3)
        ax.set(title=title, ylabel=ylabel, xlabel='Bootstrap-схема')
        ax.set_ylim(0, max(highs) * 1.24)
        ax.grid(axis='y', alpha=.25)
        fig.text(.5, .015, 'Столбцы: среднее; интервалы: минимум–максимум (не доверительные интервалы).', ha='center', fontsize=9)
        fig.tight_layout(rect=(0,.06,1,1))
        fig.savefig(output / f'{metric}.png', dpi=180)
        plt.close(fig)
    print(f'Created {len(specs)} plots: {output}')


if __name__ == '__main__':
    main()
