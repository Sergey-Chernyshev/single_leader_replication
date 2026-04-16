#!/usr/bin/env python3
"""Generate benchmark plots for HW4 (leaderless replication with quorum)."""

import json
import os

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np

RESULTS_FILE = os.path.join(os.path.dirname(__file__), 'results_hw4.json')
OUTPUT_DIR = os.path.join(os.path.dirname(__file__), 'plots_hw4')

os.makedirs(OUTPUT_DIR, exist_ok=True)

# --- Style ---
plt.rcParams.update({
    'figure.facecolor': 'white',
    'axes.facecolor': '#f9f9f9',
    'axes.grid': True,
    'grid.alpha': 0.3,
    'font.size': 11,
})

COLOR_WRITE_HEAVY = '#E53935'   # red
COLOR_READ_HEAVY  = '#1E88E5'   # blue
COLOR_STRICT      = '#F57C00'   # orange
COLOR_SLOPPY      = '#43A047'   # green
COLOR_RECOVERY    = '#7B1FA2'   # purple


def load_results():
    with open(RESULTS_FILE) as f:
        return json.load(f)


def get_part(runs, part):
    return [r for r in runs if r['part'] == part]


# ── Graph 1: Throughput vs Quorum Config (Part A) ──────────────────────────

def plot_part_a_throughput(runs):
    part_a = get_part(runs, 'A')

    quorum_labels = ['(W=3, R=3)', '(W=4, R=2)', '(W=5, R=1)']
    write_heavy = [r['throughputOpsSec'] for r in part_a if r['putRatio'] == 0.8]
    read_heavy  = [r['throughputOpsSec'] for r in part_a if r['putRatio'] == 0.2]

    x = np.arange(len(quorum_labels))
    width = 0.32

    fig, ax = plt.subplots(figsize=(10, 6))
    bars_w = ax.bar(x - width/2, write_heavy, width, label='Write-heavy (putRatio=0.8)',
                    color=COLOR_WRITE_HEAVY, edgecolor='white', linewidth=0.8)
    bars_r = ax.bar(x + width/2, read_heavy, width, label='Read-heavy (putRatio=0.2)',
                    color=COLOR_READ_HEAVY, edgecolor='white', linewidth=0.8)

    for bars in [bars_w, bars_r]:
        for bar in bars:
            h = bar.get_height()
            ax.text(bar.get_x() + bar.get_width()/2, h + 40,
                    f'{h:.0f}', ha='center', va='bottom', fontweight='bold', fontsize=10)

    ax.set_ylabel('Throughput (ops/sec)', fontsize=12)
    ax.set_xlabel('Quorum Configuration', fontsize=12)
    ax.set_title('Part A: Throughput vs Quorum Configuration', fontsize=14, fontweight='bold')
    ax.set_xticks(x)
    ax.set_xticklabels(quorum_labels, fontsize=11)
    ax.set_ylim(0, max(max(write_heavy), max(read_heavy)) * 1.18)
    ax.legend(fontsize=11, loc='upper left')

    # Annotations
    ax.annotate('W=5 waits for ALL 5 ACKs\n-> worst write throughput',
                xy=(2 - width/2, write_heavy[2]), xytext=(1.1, write_heavy[2] + 600),
                arrowprops=dict(arrowstyle='->', color='#333'), fontsize=9,
                ha='center', color='#333')
    ax.annotate('R=1 needs only 1 response\n-> best read throughput',
                xy=(2 + width/2, read_heavy[2]), xytext=(2.5, read_heavy[2] - 700),
                arrowprops=dict(arrowstyle='->', color='#333'), fontsize=9,
                ha='center', color='#333')

    plt.tight_layout()
    plt.savefig(os.path.join(OUTPUT_DIR, 'part_a_throughput.png'), dpi=150)
    plt.close()
    print('  part_a_throughput.png')


# ── Graph 2: Average Latency vs Quorum Config (Part A) ────────────────────

def plot_part_a_latency(runs):
    part_a = get_part(runs, 'A')

    quorum_labels = ['(W=3, R=3)', '(W=4, R=2)', '(W=5, R=1)']
    write_heavy_avg = [r['avgLatencyMs'] for r in part_a if r['putRatio'] == 0.8]
    read_heavy_avg  = [r['avgLatencyMs'] for r in part_a if r['putRatio'] == 0.2]
    write_heavy_p95 = [r['p95LatencyMs'] for r in part_a if r['putRatio'] == 0.8]
    read_heavy_p95  = [r['p95LatencyMs'] for r in part_a if r['putRatio'] == 0.2]

    x = np.arange(len(quorum_labels))
    width = 0.18

    fig, ax = plt.subplots(figsize=(10, 6))

    b1 = ax.bar(x - 1.5*width, write_heavy_avg, width, label='Write-heavy avg',
                color=COLOR_WRITE_HEAVY, alpha=0.85)
    b2 = ax.bar(x - 0.5*width, write_heavy_p95, width, label='Write-heavy p95',
                color=COLOR_WRITE_HEAVY, alpha=0.45, hatch='//')
    b3 = ax.bar(x + 0.5*width, read_heavy_avg, width, label='Read-heavy avg',
                color=COLOR_READ_HEAVY, alpha=0.85)
    b4 = ax.bar(x + 1.5*width, read_heavy_p95, width, label='Read-heavy p95',
                color=COLOR_READ_HEAVY, alpha=0.45, hatch='//')

    for bars in [b1, b2, b3, b4]:
        for bar in bars:
            h = bar.get_height()
            ax.text(bar.get_x() + bar.get_width()/2, h + 0.3,
                    f'{h:.1f}', ha='center', va='bottom', fontsize=8, fontweight='bold')

    ax.set_ylabel('Latency (ms)', fontsize=12)
    ax.set_xlabel('Quorum Configuration', fontsize=12)
    ax.set_title('Part A: Latency (avg & p95) vs Quorum Configuration', fontsize=14, fontweight='bold')
    ax.set_xticks(x)
    ax.set_xticklabels(quorum_labels, fontsize=11)
    ax.set_ylim(0, max(write_heavy_p95) * 1.2)
    ax.legend(fontsize=9, ncol=2, loc='upper left')
    plt.tight_layout()
    plt.savefig(os.path.join(OUTPUT_DIR, 'part_a_latency.png'), dpi=150)
    plt.close()
    print('  part_a_latency.png')


# ── Graph 3: Strict vs Sloppy Under Failure (Part B) ──────────────────────

def plot_part_b_comparison(runs):
    part_b = get_part(runs, 'B')
    strict = [r for r in part_b if r['writeQuorumMode'] == 'STRICT'][0]
    sloppy = [r for r in part_b if r['writeQuorumMode'] == 'SLOPPY'][0]

    metrics = ['throughputOpsSec', 'errorOps', 'hintsCreated', 'successOps']
    labels  = ['Throughput\n(ops/sec)', 'Error Ops', 'Hints\nCreated', 'Successful\nOps']

    strict_vals = [strict[m] for m in metrics]
    sloppy_vals = [sloppy[m] for m in metrics]

    fig, axes = plt.subplots(1, 4, figsize=(16, 5))
    fig.suptitle('Part B: Strict vs Sloppy Quorum (1 home node down, W=3, R=3)',
                 fontsize=14, fontweight='bold', y=1.02)

    for ax, label, sv, slv in zip(axes, labels, strict_vals, sloppy_vals):
        x_pos = np.array([0, 1])
        bars = ax.bar(x_pos, [sv, slv], width=0.5,
                       color=[COLOR_STRICT, COLOR_SLOPPY], edgecolor='white', linewidth=0.8)
        ax.set_xticks(x_pos)
        ax.set_xticklabels(['Strict', 'Sloppy'], fontsize=10)
        ax.set_title(label, fontsize=11, fontweight='bold')

        for bar, val in zip(bars, [sv, slv]):
            h = bar.get_height()
            ax.text(bar.get_x() + bar.get_width()/2, h + max(sv, slv) * 0.02,
                    f'{val}', ha='center', va='bottom', fontweight='bold', fontsize=11)

        # Set y-limit to make bars visible even for small values
        ymax = max(sv, slv)
        ax.set_ylim(0, ymax * 1.2 if ymax > 0 else 1)

    plt.tight_layout()
    plt.savefig(os.path.join(OUTPUT_DIR, 'part_b_comparison.png'), dpi=150, bbox_inches='tight')
    plt.close()
    print('  part_b_comparison.png')


# ── Graph 4: Node Recovery via Anti-Entropy (Part C) ──────────────────────

def plot_part_c_recovery(runs):
    part_c = get_part(runs, 'C')[0]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10, 5))
    fig.suptitle('Part C: Anti-Entropy Recovery (Merkle Tree)',
                 fontsize=14, fontweight='bold')

    # Recovered keys
    bar1 = ax1.bar(['Recovered\nKeys'], [part_c['antiEntropyRecoveredKeys']],
                   color=COLOR_RECOVERY, width=0.4, edgecolor='white')
    ax1.set_ylabel('Number of keys', fontsize=12)
    ax1.set_title('Keys Restored via Merkle Diff', fontsize=11, fontweight='bold')
    ax1.text(0, part_c['antiEntropyRecoveredKeys'] + 10,
             f"{part_c['antiEntropyRecoveredKeys']}", ha='center', fontweight='bold', fontsize=14)
    ax1.set_ylim(0, part_c['antiEntropyRecoveredKeys'] * 1.2)

    # Recovery time
    bar2 = ax2.bar(['Recovery\nTime'], [part_c['nodeRecoveryTimeMs']],
                   color=COLOR_RECOVERY, width=0.4, alpha=0.7, edgecolor='white')
    ax2.set_ylabel('Time (ms)', fontsize=12)
    ax2.set_title('Full Node Recovery Duration', fontsize=11, fontweight='bold')
    ax2.text(0, part_c['nodeRecoveryTimeMs'] + 8,
             f"{part_c['nodeRecoveryTimeMs']} ms", ha='center', fontweight='bold', fontsize=14)
    ax2.set_ylim(0, part_c['nodeRecoveryTimeMs'] * 1.3)

    plt.tight_layout()
    plt.savefig(os.path.join(OUTPUT_DIR, 'part_c_recovery.png'), dpi=150)
    plt.close()
    print('  part_c_recovery.png')


# ── Graph 5 (bonus): Stale Read Rate by Quorum Config ─────────────────────

def plot_stale_reads(runs):
    part_a = get_part(runs, 'A')

    quorum_labels = ['(W=3, R=3)', '(W=4, R=2)', '(W=5, R=1)']
    write_heavy = [r['staleReadCount'] for r in part_a if r['putRatio'] == 0.8]
    read_heavy  = [r['staleReadCount'] for r in part_a if r['putRatio'] == 0.2]

    x = np.arange(len(quorum_labels))
    width = 0.32

    fig, ax = plt.subplots(figsize=(10, 6))
    bars_w = ax.bar(x - width/2, write_heavy, width, label='Write-heavy (putRatio=0.8)',
                    color=COLOR_WRITE_HEAVY, edgecolor='white', linewidth=0.8)
    bars_r = ax.bar(x + width/2, read_heavy, width, label='Read-heavy (putRatio=0.2)',
                    color=COLOR_READ_HEAVY, edgecolor='white', linewidth=0.8)

    for bars in [bars_w, bars_r]:
        for bar in bars:
            h = bar.get_height()
            ax.text(bar.get_x() + bar.get_width()/2, h + 0.3,
                    f'{h}', ha='center', va='bottom', fontweight='bold', fontsize=11)

    ax.set_ylabel('Stale Read Count', fontsize=12)
    ax.set_xlabel('Quorum Configuration', fontsize=12)
    ax.set_title('Stale Reads by Quorum Configuration (lower R = more stale reads)',
                 fontsize=14, fontweight='bold')
    ax.set_xticks(x)
    ax.set_xticklabels(quorum_labels, fontsize=11)
    ax.set_ylim(0, max(max(write_heavy), max(read_heavy)) * 1.3)
    ax.legend(fontsize=11, loc='upper left')

    ax.annotate('R=1: only 1 replica queried\n-> highest chance of stale data',
                xy=(2, max(write_heavy[2], read_heavy[2])),
                xytext=(1.0, max(write_heavy[2], read_heavy[2]) + 5),
                arrowprops=dict(arrowstyle='->', color='#333'), fontsize=9,
                ha='center', color='#333')

    plt.tight_layout()
    plt.savefig(os.path.join(OUTPUT_DIR, 'part_a_stale_reads.png'), dpi=150)
    plt.close()
    print('  part_a_stale_reads.png')


# ── Main ───────────────────────────────────────────────────────────────────

if __name__ == '__main__':
    print(f'Reading {RESULTS_FILE}')
    runs = load_results()
    print(f'Found {len(runs)} runs')
    print('Generating plots...')
    plot_part_a_throughput(runs)
    plot_part_a_latency(runs)
    plot_part_b_comparison(runs)
    plot_part_c_recovery(runs)
    plot_stale_reads(runs)
    print(f'Done! Plots saved to {OUTPUT_DIR}/')
