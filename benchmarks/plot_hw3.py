#!/usr/bin/env python3
"""Generate benchmark plots for HW3 (multi-leader replication)."""

import csv
import os
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np

RESULTS_FILE = os.path.join(os.path.dirname(__file__), 'results.csv')
OUTPUT_DIR = os.path.join(os.path.dirname(__file__), 'plots_hw3')

os.makedirs(OUTPUT_DIR, exist_ok=True)

def read_csv():
    rows = []
    with open(RESULTS_FILE) as f:
        reader = csv.DictReader(f)
        for row in reader:
            rows.append(row)
    return rows

def plot_part_a_throughput(rows):
    """Part A: Topology comparison — throughput bar chart (putRatio=0.8)"""
    data = {}
    for r in rows:
        if r['clusterMode'] == 'MULTI' and r['putRatio'] == '0.8' and r['threads'] == '16':
            topo = r['topology']
            if topo not in data:
                data[topo] = float(r['throughputOpsSec'])

    if not data:
        print("No Part A data for throughput")
        return

    topos = ['MESH', 'RING', 'STAR']
    vals = [data.get(t, 0) for t in topos]
    colors = ['#2196F3', '#4CAF50', '#FF9800']

    fig, ax = plt.subplots(figsize=(8, 5))
    bars = ax.bar(topos, vals, color=colors, width=0.5)
    ax.set_ylabel('Throughput (ops/sec)')
    ax.set_title('Part A: Throughput по топологиям (putRatio=0.8)')
    for bar, val in zip(bars, vals):
        ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 10,
                f'{val:.0f}', ha='center', va='bottom', fontweight='bold')
    plt.tight_layout()
    plt.savefig(os.path.join(OUTPUT_DIR, 'part_a_throughput.png'), dpi=150)
    plt.close()
    print("  part_a_throughput.png")

def plot_part_a_latency(rows):
    """Part A: Topology comparison — latency percentiles (putRatio=0.8)"""
    data = {}
    for r in rows:
        if r['clusterMode'] == 'MULTI' and r['putRatio'] == '0.8' and r['threads'] == '16':
            topo = r['topology']
            if topo not in data:
                data[topo] = {
                    'avg': float(r['avgMs']),
                    'p50': int(r['p50Ms']),
                    'p75': int(r['p75Ms']),
                    'p95': int(r['p95Ms']),
                    'p99': int(r['p99Ms']),
                }

    if not data:
        print("No Part A data for latency")
        return

    topos = ['MESH', 'RING', 'STAR']
    metrics = ['avg', 'p50', 'p75', 'p95', 'p99']
    x = np.arange(len(metrics))
    width = 0.25
    colors = ['#2196F3', '#4CAF50', '#FF9800']

    fig, ax = plt.subplots(figsize=(10, 5))
    for i, topo in enumerate(topos):
        if topo in data:
            vals = [data[topo][m] for m in metrics]
            ax.bar(x + i * width, vals, width, label=topo, color=colors[i])

    ax.set_ylabel('Latency (ms)')
    ax.set_title('Part A: Latency по топологиям (putRatio=0.8)')
    ax.set_xticks(x + width)
    ax.set_xticklabels(metrics)
    ax.legend()
    plt.tight_layout()
    plt.savefig(os.path.join(OUTPUT_DIR, 'part_a_latency.png'), dpi=150)
    plt.close()
    print("  part_a_latency.png")

def plot_part_a_convergence(rows):
    """Part A: Convergence time comparison"""
    data = {}
    for r in rows:
        if r['clusterMode'] == 'MULTI' and r['putRatio'] == '0.8' and r['threads'] == '16':
            topo = r['topology']
            if topo not in data:
                data[topo] = int(r['convergenceMs'])

    if not data:
        print("No Part A data for convergence")
        return

    topos = ['MESH', 'RING', 'STAR']
    vals = [data.get(t, 0) for t in topos]
    colors = ['#2196F3', '#4CAF50', '#FF9800']

    fig, ax = plt.subplots(figsize=(8, 5))
    bars = ax.bar(topos, vals, color=colors, width=0.5)
    ax.set_ylabel('Convergence time (ms)')
    ax.set_title('Part A: Время схождения по топологиям (putRatio=0.8)')
    for bar, val in zip(bars, vals):
        ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.3,
                f'{val}ms', ha='center', va='bottom', fontweight='bold')
    plt.tight_layout()
    plt.savefig(os.path.join(OUTPUT_DIR, 'part_a_convergence.png'), dpi=150)
    plt.close()
    print("  part_a_convergence.png")

def plot_part_b_conflict(rows):
    """Part B: Conflict intensity — keySpace=5 vs keySpace=10000"""
    data = {}
    for r in rows:
        if r['clusterMode'] == 'MULTI' and r['putRatio'] == '1' and r['threads'] == '32':
            ks = r['keySpace']
            data[ks] = {
                'throughput': float(r['throughputOpsSec']),
                'avg': float(r['avgMs']),
                'p95': int(r['p95Ms']),
                'p99': int(r['p99Ms']),
                'convergence': int(r['convergenceMs']),
            }

    if len(data) < 2:
        print("No Part B data")
        return

    labels = ['keySpace=5\n(high conflict)', 'keySpace=10000\n(low conflict)']
    metrics = ['throughput', 'avg', 'p95', 'p99']
    titles = ['Throughput (ops/sec)', 'Avg latency (ms)', 'p95 latency (ms)', 'p99 latency (ms)']

    fig, axes = plt.subplots(1, 4, figsize=(16, 4))
    colors = ['#F44336', '#4CAF50']

    for ax, metric, title in zip(axes, metrics, titles):
        vals = [data.get('5', {}).get(metric, 0), data.get('10000', {}).get(metric, 0)]
        bars = ax.bar(labels, vals, color=colors, width=0.5)
        ax.set_title(title)
        for bar, val in zip(bars, vals):
            ax.text(bar.get_x() + bar.get_width()/2, bar.get_height(),
                    f'{val:.0f}', ha='center', va='bottom', fontsize=9, fontweight='bold')

    fig.suptitle('Part B: Влияние конфликтности (mesh, putRatio=1.0, threads=32)', fontweight='bold')
    plt.tight_layout()
    plt.savefig(os.path.join(OUTPUT_DIR, 'part_b_conflict.png'), dpi=150)
    plt.close()
    print("  part_b_conflict.png")

def plot_part_c_comparison(rows):
    """Part C: Single-leader vs Multi-leader"""
    configs = [
        ('SINGLE async RF=1', 'SINGLE', 'ASYNC', '1'),
        ('SINGLE sync RF=3', 'SINGLE', 'SYNC', '3'),
        ('MULTI mesh', 'MULTI', None, None),
        ('MULTI star', 'MULTI', None, None),
    ]

    data = {}
    # Single async RF=1
    for r in rows:
        if r['clusterMode'] == 'SINGLE' and r['replicationMode'] == 'ASYNC' and r['rf'] == '1':
            data['SINGLE async RF=1'] = float(r['throughputOpsSec'])
    # Single sync RF=3
    for r in rows:
        if r['clusterMode'] == 'SINGLE' and r['replicationMode'] == 'SYNC' and r['rf'] == '3':
            data['SINGLE sync RF=3'] = float(r['throughputOpsSec'])
    # Multi mesh (first match with threads=16, putRatio=0.8)
    for r in rows:
        if r['clusterMode'] == 'MULTI' and r['topology'] == 'MESH' and r['putRatio'] == '0.8' and r['threads'] == '16':
            data['MULTI mesh'] = float(r['throughputOpsSec'])
            break
    # Multi star
    for r in rows:
        if r['clusterMode'] == 'MULTI' and r['topology'] == 'STAR' and r['putRatio'] == '0.8' and r['threads'] == '16':
            data['MULTI star'] = float(r['throughputOpsSec'])
            break

    if len(data) < 2:
        print("No Part C data")
        return

    labels = list(data.keys())
    vals = list(data.values())
    colors = ['#9E9E9E', '#757575', '#2196F3', '#FF9800']

    fig, ax = plt.subplots(figsize=(10, 5))
    bars = ax.bar(labels, vals, color=colors[:len(labels)], width=0.5)
    ax.set_ylabel('Throughput (ops/sec)')
    ax.set_title('Part C: Single-leader vs Multi-leader (putRatio=0.8, threads=16)')
    for bar, val in zip(bars, vals):
        ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 10,
                f'{val:.0f}', ha='center', va='bottom', fontweight='bold')
    plt.tight_layout()
    plt.savefig(os.path.join(OUTPUT_DIR, 'part_c_comparison.png'), dpi=150)
    plt.close()
    print("  part_c_comparison.png")


if __name__ == '__main__':
    print("Reading", RESULTS_FILE)
    rows = read_csv()
    print(f"Found {len(rows)} rows")
    print("Generating plots...")
    plot_part_a_throughput(rows)
    plot_part_a_latency(rows)
    plot_part_a_convergence(rows)
    plot_part_b_conflict(rows)
    plot_part_c_comparison(rows)
    print(f"Done! Plots saved to {OUTPUT_DIR}/")
