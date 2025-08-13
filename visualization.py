# %%
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns
from config import CURRENT_MAX_BLOCK
import warnings

warnings.filterwarnings('ignore')

# Set style for better visualizations
plt.style.use('default')
sns.set_palette("husl")
plt.rcParams['figure.figsize'] = (12, 8)

def plot_distribution_histogram(data_df, title, account_type, color='#627EEA'):
    """Create a histogram for lifespan distribution"""
    plt.figure(figsize=(14, 8))
    plt.bar(data_df['lifespan_bin'], data_df['count'], 
            width=900, alpha=0.8, edgecolor=color, color=color)
    
    plt.ylabel('Count (log scale)', fontsize=12)
    plt.xlabel('Lifespan (blocks)', fontsize=12)
    plt.title(title, fontsize=14, fontweight='bold')
    plt.yscale('log')
    plt.grid(True, alpha=0.3)
    
    # Add summary statistics as text
    total_accounts = data_df['count'].sum()
    plt.text(0.02, 0.98, f'Total {account_type}: {total_accounts:,}', 
             transform=plt.gca().transAxes, fontsize=12, 
             verticalalignment='top', bbox=dict(boxstyle='round', facecolor='wheat', alpha=0.8))
    
    plt.tight_layout()
    plt.show()

def create_boxplot_from_quantiles(df, title="Accounts Lifespan by Ethereum Network Upgrades"):
    """Create boxplot using pre-calculated quantiles"""
    plt.figure(figsize=(16, 10))
    
    # Prepare data for boxplot
    era_names = df['creation_era'].tolist()
    
    # Create box plot data structure
    boxplot_data = []
    theoretical_max_lifespans = []
    
    for idx, row in df.iterrows():
        # Create a simulated distribution based on quantiles
        min_val = row['min_lifespan']
        q25 = row['p25_lifespan'] 
        median = row['p50_lifespan']
        q75 = row['p75_lifespan']
        q90 = row['p90_lifespan']
        max_val = row['max_lifespan']
        
        # Calculate theoretical maximum lifespan
        theoretical_max = CURRENT_MAX_BLOCK - row['block_start']
        theoretical_max_lifespans.append(theoretical_max)
        
        # Create artificial data points that represent the distribution
        artificial_data = [
            min_val,
            q25, q25, q25,  # More points at Q25
            median, median, median, median, median,  # Most points at median
            q75, q75, q75,  # More points at Q75
            q90, q90,  # Some points at Q90
            max_val
        ]
        
        boxplot_data.append(artificial_data)
    
    # Create the boxplot
    bp = plt.boxplot(boxplot_data, labels=era_names, patch_artist=True)
    
    # Customize the boxplot
    for patch in bp['boxes']:
        patch.set_facecolor('#627EEA')
        patch.set_alpha(0.7)
    
    for element in ['whiskers', 'fliers', 'medians', 'caps']:
        plt.setp(bp[element], color='#2E4BC6')
    
    # Add theoretical maximum lifespan as points only (no lines, but with legend)
    x_positions = range(1, len(era_names) + 1)
    plt.scatter(x_positions, theoretical_max_lifespans, color='red', s=20, alpha=0.8, 
                zorder=5, label='Max Possible Lifespan')
    
    plt.ylabel('Lifespan (blocks)', fontsize=12)
    plt.xlabel('Timeline', fontsize=12)
    plt.title(title, fontsize=14, fontweight='bold')
    plt.xticks(rotation=45)
    plt.grid(True, alpha=0.3)
    plt.legend()
    
    plt.tight_layout()
    plt.show()

def plot_accounts_per_block_comparison(contracts_df, eoa_df):
    """Create a bar chart comparison of accounts per block"""
    plt.figure(figsize=(16, 10))
    
    # Set up the bar positions
    eras = contracts_df['creation_era'].tolist()
    x_pos = np.arange(len(eras))
    width = 0.35
    
    # Extract accounts_per_block data
    contracts_accounts_per_block = contracts_df['accounts_per_block'].tolist()
    eoa_accounts_per_block = eoa_df['accounts_per_block'].tolist()
    
    # Create the bars
    bars1 = plt.bar(x_pos - width/2, contracts_accounts_per_block, width, 
                    label='Contracts', color='#ff6b35', alpha=0.8)
    bars2 = plt.bar(x_pos + width/2, eoa_accounts_per_block, width,
                    label='EOAs', color='#627EEA', alpha=0.8)
    
    # Customize the chart
    plt.xlabel('Ethereum Network Upgrade Eras', fontsize=12)
    plt.ylabel('New accounts seen per block', fontsize=12)
    plt.title('New Accounts Seen per Block: Contracts vs EOAs by Timeline', fontsize=14, fontweight='bold')
    plt.xticks(x_pos, eras, rotation=45, ha='right')
    plt.legend()
    plt.grid(True, alpha=0.3)
    
    # Add value labels on bars
    def add_value_labels(bars):
        for bar in bars:
            height = bar.get_height()
            plt.text(bar.get_x() + bar.get_width()/2., height + height*0.01,
                    f'{height:.3f}', ha='center', va='bottom', fontsize=8)
    
    add_value_labels(bars1)
    add_value_labels(bars2)
    
    plt.tight_layout()
    plt.show()

def plot_zero_lifespan_timeline(timeline_df, account_type):
    """Plot zero lifespan analysis by timeline"""
    fig, ax1 = plt.subplots(figsize=(16, 10))
    
    # Prepare data
    eras = timeline_df['creation_era'].tolist()
    zero_percentages = timeline_df['zero_lifespan_percentage'].tolist()
    accounts_per_block = timeline_df['accounts_per_block'].tolist()
    
    # Use the pre-calculated per-block metrics from the query
    zero_per_block = timeline_df['zero_lifespan_accounts_per_block'].tolist()
    non_zero_per_block = timeline_df['non_zero_lifespan_accounts_per_block'].tolist()
    
    # Set up positions and width for bars
    x_pos = np.arange(len(eras))
    width = 0.6
    
    # Create the stacked bars (accounts per block)
    bars_zero = ax1.bar(x_pos, zero_per_block, width, 
                       label=f'Zero Lifespan {account_type} per Block', color='#ff6b35', alpha=0.8)
    bars_non_zero = ax1.bar(x_pos, non_zero_per_block, width, 
                           bottom=zero_per_block, label=f'Non-Zero Lifespan {account_type} per Block', 
                           color='#627EEA', alpha=0.8)
    
    # Customize the primary y-axis (accounts per block)
    ax1.set_xlabel('Timeline', fontsize=12)
    ax1.set_ylabel(f'{account_type} per Block', fontsize=12, color='black')
    ax1.set_xticks(x_pos)
    ax1.set_xticklabels(eras, rotation=45, ha='right')
    ax1.tick_params(axis='y', labelcolor='black')
    ax1.grid(True, alpha=0.3, axis='y')
    
    # Add percentage labels inside zero lifespan bars (if bar is large enough)
    max_total_per_block = max(accounts_per_block)
    
    for i, (zero_pb, pct) in enumerate(zip(zero_per_block, zero_percentages)):
        # Only add percentage label if the zero bar is tall enough (at least 3% of max height)
        if zero_pb > max_total_per_block * 0.03:
            ax1.text(i, zero_pb/2, f'{pct:.1f}%', 
                    ha='center', va='center', fontsize=9, color='white', fontweight='bold')
    
    # Add total accounts per block labels above bars
    for i, total_pb in enumerate(accounts_per_block):
        ax1.text(i, total_pb + max_total_per_block * 0.01, f'{total_pb:.3f}', 
                 ha='center', va='bottom', fontsize=10, fontweight='bold')
    
    # Title and legend
    plt.title(f'Zero Lifespan {account_type} per Block by Timeline', 
              fontsize=14, fontweight='bold', pad=20)
    ax1.legend(loc='upper left')
    
    plt.tight_layout()
    plt.show()

def plot_contract_size_stacked_bar(size_df):
    """Create stacked bar chart for contract size analysis"""
    fig, ax = plt.subplots(figsize=(14, 10))
    
    # Prepare data
    categories = size_df['size_category'].tolist()
    zero_counts = size_df['zero_lifespan_count'].tolist()
    non_zero_counts = (size_df['contract_count'] - size_df['zero_lifespan_count']).tolist()
    zero_percentages = size_df['zero_lifespan_percentage'].tolist()
    total_counts = size_df['contract_count'].tolist()
    
    # Set up positions and width for bars
    x_pos = np.arange(len(categories))
    width = 0.6
    
    # Create the stacked bars
    bars_zero = ax.bar(x_pos, zero_counts, width, 
                       label='Zero Lifespan Contracts', color='#ff6b35', alpha=0.8)
    bars_non_zero = ax.bar(x_pos, non_zero_counts, width, 
                           bottom=zero_counts, label='Non-Zero Lifespan Contracts', 
                           color='#627EEA', alpha=0.8)
    
    # Customize the chart
    ax.set_xlabel('Contract Size Category', fontsize=14)
    ax.set_ylabel('Contract Count', fontsize=14)
    ax.set_title('Zero vs Non-Zero Lifespan Contracts by Size Category', 
                 fontsize=16, fontweight='bold', pad=20)
    ax.set_xticks(x_pos)
    ax.set_xticklabels(categories, rotation=45, ha='right', fontsize=12)
    ax.tick_params(axis='y', labelsize=12)
    ax.grid(True, alpha=0.3, axis='y')
    
    # Add percentage labels inside zero lifespan bars (if bar is large enough)
    max_total = max(total_counts)
    
    for i, (zero_count, pct, total_count) in enumerate(zip(zero_counts, zero_percentages, total_counts)):
        # Only add percentage label if the zero bar is tall enough (at least 3% of max height)
        if zero_count > max_total * 0.03:
            ax.text(i, zero_count/2, f'{pct:.1f}%', 
                    ha='center', va='center', fontsize=11, color='white', fontweight='bold')
    
    # Add total count labels above bars
    for i, total_count in enumerate(total_counts):
        ax.text(i, total_count + max_total * 0.01, f'{total_count:,}', 
                ha='center', va='bottom', fontsize=11, fontweight='bold')
    
    # Add legend
    ax.legend(loc='upper right', fontsize=12)
    
    plt.tight_layout()
    plt.show()

def plot_storage_usage_pie_chart(storage_usage_df):
    """Create pie chart showing contracts with vs without storage slots"""
    plt.figure(figsize=(10, 8))
    
    # Data for pie chart
    labels = ['With storage slot', 'Without storage slot']
    sizes = [
        storage_usage_df['contracts_with_storage_slots'].values[0],
        storage_usage_df['contracts_without_storage_slots'].values[0]
    ]
    colors = ['#627EEA', '#ff6b35']
    
    # Create pie chart with custom autopct function to show both percentage and count
    def autopct_format(pct):
        absolute = int(pct/100.*sum(sizes))
        return f'{pct:.1f}%\n({absolute:,})'
    
    wedges, texts, autotexts = plt.pie(sizes, labels=labels, colors=colors, autopct=autopct_format,
                                       startangle=90)
    
    # Customize the text
    for autotext in autotexts:
        autotext.set_color('white')
        autotext.set_fontweight('bold')
        autotext.set_fontsize(12)
    
    for text in texts:
        text.set_fontsize(12)
        text.set_fontweight('bold')
    
    plt.title('Distribution of Contracts by Storage Usage', 
              fontsize=16, fontweight='bold', pad=20)
    
    # Add total count as subtitle
    total_contracts = storage_usage_df['count'].values[0]
    plt.figtext(0.5, 0.02, f'Total Contracts: {total_contracts:,}', 
                ha='center', fontsize=12, style='italic')
    
    plt.axis('equal')  # Equal aspect ratio ensures that pie is drawn as a circle
    plt.tight_layout()
    plt.show()

def plot_token_storage_boxplot(combined_tokens_df):
    """Create boxplot for total_storage_slots by token type"""
    # Filter out contracts with null total_storage_slots for the boxplot
    combined_tokens_filtered = combined_tokens_df.dropna(subset=['total_storage_slots'])
    
    plt.figure(figsize=(12, 8))
    
    # Prepare data for boxplot
    erc20_storage = combined_tokens_filtered[combined_tokens_filtered['token_type'] == 'ERC20']['total_storage_slots']
    erc721_storage = combined_tokens_filtered[combined_tokens_filtered['token_type'] == 'ERC721']['total_storage_slots']
    
    # Create boxplot
    box_data = [erc20_storage, erc721_storage]
    labels = ['ERC20', 'ERC721']
    
    bp = plt.boxplot(box_data, labels=labels, patch_artist=True, showfliers=True)
    
    # Customize the boxplot
    colors = ['#627EEA', '#ff6b35']
    for patch, color in zip(bp['boxes'], colors):
        patch.set_facecolor(color)
        patch.set_alpha(0.7)
    
    for element in ['whiskers', 'fliers', 'medians', 'caps']:
        plt.setp(bp[element], color='#2E4BC6')
    
    plt.ylabel('Total Storage Slots (log scale)', fontsize=12)
    plt.xlabel('Token Type', fontsize=12)
    plt.title('Distribution of Storage Slots: ERC20 vs ERC721 Contracts', fontsize=14, fontweight='bold')
    plt.yscale('log')
    plt.grid(True, alpha=0.3, axis='y')
    
    # Add summary statistics as text
    stats_text = f"ERC20: n={len(erc20_storage):,}, median={erc20_storage.median():.0f}\n"
    stats_text += f"ERC721: n={len(erc721_storage):,}, median={erc721_storage.median():.0f}"
    
    plt.text(0.02, 0.98, stats_text, transform=plt.gca().transAxes, fontsize=10,
             verticalalignment='top', bbox=dict(boxstyle='round', facecolor='wheat', alpha=0.8))
    
    plt.tight_layout()
    plt.show()

def plot_token_slot_lifespan_boxplot(combined_tokens_df):
    """Create boxplot for median slot lifespan (q50_slot_lifespan) by token type"""
    plt.figure(figsize=(12, 8))
    
    # Filter out contracts with null q50_slot_lifespan for the boxplot
    combined_tokens_q50_filtered = combined_tokens_df.dropna(subset=['q50_slot_lifespan'])
    
    # Prepare data for boxplot
    erc20_q50_lifespan = combined_tokens_q50_filtered[combined_tokens_q50_filtered['token_type'] == 'ERC20']['q50_slot_lifespan']
    erc721_q50_lifespan = combined_tokens_q50_filtered[combined_tokens_q50_filtered['token_type'] == 'ERC721']['q50_slot_lifespan']
    
    # Create boxplot
    box_data = [erc20_q50_lifespan, erc721_q50_lifespan]
    labels = ['ERC20', 'ERC721']
    
    bp = plt.boxplot(box_data, labels=labels, patch_artist=True, showfliers=True)
    
    # Customize the boxplot
    colors = ['#627EEA', '#ff6b35']
    for patch, color in zip(bp['boxes'], colors):
        patch.set_facecolor(color)
        patch.set_alpha(0.7)
    
    for element in ['whiskers', 'fliers', 'medians', 'caps']:
        plt.setp(bp[element], color='#2E4BC6')
    
    plt.ylabel('Median Slot Lifespan (blocks, log scale)', fontsize=12)
    plt.xlabel('Token Type', fontsize=12)
    plt.title('Distribution of Median Storage Slot Lifespan: ERC20 vs ERC721 Contracts', fontsize=14, fontweight='bold')
    plt.yscale('log')
    plt.grid(True, alpha=0.3, axis='y')
    
    # Add summary statistics as text
    stats_text = f"ERC20: n={len(erc20_q50_lifespan):,}, median={erc20_q50_lifespan.median():.0f}\n"
    stats_text += f"ERC721: n={len(erc721_q50_lifespan):,}, median={erc721_q50_lifespan.median():.0f}"
    
    plt.text(0.02, 0.98, stats_text, transform=plt.gca().transAxes, fontsize=10,
             verticalalignment='top', bbox=dict(boxstyle='round', facecolor='wheat', alpha=0.8))
    
    plt.tight_layout()
    plt.show()

def print_summary_statistics(contracts_df, eoa_df):
    """Print summary statistics for temporal analysis"""
    print("\n=== Summary Statistics ===")
    print(f"Total Contract Accounts: {contracts_df['account_count'].sum():,}")
    print(f"Total EOA Accounts: {eoa_df['account_count'].sum():,}")
    print(f"Average Contracts per Block (overall): {contracts_df['accounts_per_block'].mean():.6f}")
    print(f"Average EOAs per Block (overall): {eoa_df['accounts_per_block'].mean():.6f}")
    
    # Show top 5 eras by activity
    print(f"\nTop 5 Eras by Contract Creation Rate:")
    top_contract_eras = contracts_df.nlargest(5, 'accounts_per_block')[['creation_era', 'accounts_per_block']]
    for _, row in top_contract_eras.iterrows():
        print(f"  {row['creation_era']}: {row['accounts_per_block']:.6f} contracts/block")
    
    print(f"\nTop 5 Eras by EOA Creation Rate:")
    top_eoa_eras = eoa_df.nlargest(5, 'accounts_per_block')[['creation_era', 'accounts_per_block']]
    for _, row in top_eoa_eras.iterrows():
        print(f"  {row['creation_era']}: {row['accounts_per_block']:.6f} EOAs/block")

def print_token_storage_statistics(combined_tokens_df):
    """Print detailed statistics for token contract storage"""
    combined_tokens_filtered = combined_tokens_df.dropna(subset=['total_storage_slots'])
    
    print("\n=== Storage Slot Statistics by Token Type ===")
    
    for token_type in ['ERC20', 'ERC721']:
        data = combined_tokens_filtered[combined_tokens_filtered['token_type'] == token_type]['total_storage_slots']
        
        print(f"\n{token_type} Contracts:")
        print(f"  Count: {len(data):,}")
        print(f"  Mean: {data.mean():.2f}")
        print(f"  Median: {data.median():.0f}")
        print(f"  Min: {data.min():.0f}")
        print(f"  Max: {data.max():.0f}")
        print(f"  Q25: {data.quantile(0.25):.0f}")
        print(f"  Q75: {data.quantile(0.75):.0f}")
        print(f"  Std: {data.std():.2f}")

def print_storage_usage_summary(storage_usage_df):
    """Print contract storage usage summary"""
    total_contracts = storage_usage_df['count'].values[0]
    with_storage = storage_usage_df['contracts_with_storage_slots'].values[0]
    without_storage = storage_usage_df['contracts_without_storage_slots'].values[0]
    
    print(f"\n=== Contract Storage Usage Summary ===")
    print(f"Total Contracts: {total_contracts:,}")
    print(f"Contracts with Storage: {with_storage:,} ({with_storage/total_contracts*100:.2f}%)")
    print(f"Contracts without Storage: {without_storage:,} ({without_storage/total_contracts*100:.2f}%)") 