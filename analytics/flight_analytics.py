#!/usr/bin/env python3
"""
Flight Analytics and Visualization Script
Based on load_historical_data.py structure

This script runs analytics queries on the flights_raw table and creates visualizations.
"""

import os
import logging
import argparse
from typing import Dict, Any, Optional
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
from google.cloud import bigquery
from datetime import datetime

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Colour-vision-safe categorical order; always assigned from the first slot
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac"]
CHART_STYLE = {
    "font.size": 10,
    "text.color": "#191919",
    "axes.labelcolor": "#666666",
    "xtick.color": "#666666",
    "ytick.color": "#666666",
    "axes.edgecolor": "#c2c2c2",
    "grid.color": "#e7e7e7",
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.spines.left": False,
}


class FlightAnalytics:
    """Analytics and visualization for historical flight data"""
    
    def __init__(
        self,
        project_id: str,
        dataset_id: str = "aero_dataset",
        table_id: str = "flights_raw"
    ):
        """
        Initialize analytics engine
        
        Args:
            project_id: GCP project ID
            dataset_id: BigQuery dataset ID
            table_id: BigQuery table ID (flights_raw)
        """
        self.project_id = project_id
        self.dataset_id = dataset_id
        self.table_id = table_id
        self.table_ref = f"{project_id}.{dataset_id}.{table_id}"
        
        # Initialize BigQuery client
        self.bq_client = bigquery.Client(project=project_id)
        
        # Set visualization style
        sns.set_style("whitegrid")
        plt.rcParams.update(CHART_STYLE)
        
        logger.info(f"Analytics initialized for {self.table_ref}")
    
    def get_table_info(self) -> Dict[str, Any]:
        """
        Get basic table information
        
        Returns:
            Dictionary with table statistics
        """
        query = f"""
        SELECT
            COUNT(*) as total_rows,
            COUNT(DISTINCT Year) as unique_years,
            MIN(Year) as min_year,
            MAX(Year) as max_year,
            COUNT(DISTINCT Reporting_Airline) as unique_airlines,
            COUNT(DISTINCT Origin) as unique_origins,
            COUNT(DISTINCT Dest) as unique_destinations
        FROM `{self.table_ref}`
        """
        
        try:
            result = self.bq_client.query(query).to_dataframe()
            info = result.to_dict('records')[0]
            logger.info(f"Table info: {info['total_rows']:,} rows, {info['min_year']}-{info['max_year']}")
            return info
        except Exception as e:
            logger.error(f"Error getting table info: {e}")
            return {}
    
    def _run(self, query: str, label: str) -> pd.DataFrame:
        """Run a query and return an empty frame if it fails"""
        try:
            df = self.bq_client.query(query).to_dataframe()
            logger.info(f"Retrieved {label}: {len(df)} rows")
            return df
        except Exception as e:
            logger.error(f"Error querying {label}: {e}")
            return pd.DataFrame()

    # Shared by every grouped query, so the metrics mean the same thing everywhere.
    # Delay rates use departed flights only (DepDel15 is null for cancelled ones).
    METRICS = """
            COUNT(*) as total_flights,
            COUNT(*) * 1.0 / COUNT(DISTINCT FlightDate) as flights_per_day,
            AVG(DepDelay) as avg_departure_delay,
            AVG(ArrDelay) as avg_arrival_delay,
            100 * AVG(DepDel15) as delay_rate_15min,
            SUM(CASE WHEN Cancelled = 1 THEN 1 ELSE 0 END) as cancelled_flights,
            100.0 * SUM(CASE WHEN Cancelled = 1 THEN 1 ELSE 0 END) / COUNT(*) as cancellation_rate
    """

    def query_delays_by_year(self) -> pd.DataFrame:
        """
        Query: Delays by year

        The cause columns are total minutes. BTS records causes only for flights
        that arrived 15 or more minutes late, from June 2003 on.
        """
        return self._run(f"""
        SELECT
            Year,
            {self.METRICS},
            SUM(CASE WHEN DepDel15 = 1 THEN 1 ELSE 0 END) as delayed_flights_15min,
            SUM(CarrierDelay) as carrier_delay_minutes,
            SUM(WeatherDelay) as weather_delay_minutes,
            SUM(NASDelay) as nas_delay_minutes,
            SUM(SecurityDelay) as security_delay_minutes,
            SUM(LateAircraftDelay) as late_aircraft_delay_minutes
        FROM `{self.table_ref}`
        WHERE Year IS NOT NULL
        GROUP BY Year
        ORDER BY Year
        """, "delays by year")

    def query_top_airlines_by_delays(self, limit: int = 20) -> pd.DataFrame:
        """Query: Largest airlines with their delay and cancellation rates"""
        return self._run(f"""
        SELECT
            Reporting_Airline,
            MIN(Year) as first_year,
            MAX(Year) as last_year,
            {self.METRICS}
        FROM `{self.table_ref}`
        WHERE Reporting_Airline IS NOT NULL
        GROUP BY Reporting_Airline
        ORDER BY total_flights DESC
        LIMIT {limit}
        """, "top airlines")

    def query_top_routes(self, limit: int = 30) -> pd.DataFrame:
        """Query: Busiest routes with their delay and cancellation rates"""
        return self._run(f"""
        SELECT
            CONCAT(Origin, ' → ', Dest) as route,
            Origin,
            Dest,
            AVG(Distance) as avg_distance,
            {self.METRICS}
        FROM `{self.table_ref}`
        WHERE Origin IS NOT NULL AND Dest IS NOT NULL
        GROUP BY Origin, Dest
        ORDER BY total_flights DESC
        LIMIT {limit}
        """, "top routes")

    def query_monthly_trends(self) -> pd.DataFrame:
        """Query: Seasonality, by calendar month across all years"""
        return self._run(f"""
        SELECT
            Month,
            {self.METRICS}
        FROM `{self.table_ref}`
        WHERE Month IS NOT NULL
        GROUP BY Month
        ORDER BY Month
        """, "monthly trends")

    def query_day_of_week_analysis(self) -> pd.DataFrame:
        """Query: Analysis by day of week"""
        return self._run(f"""
        SELECT
            DayOfWeek,
            CASE DayOfWeek
                WHEN 1 THEN 'Mon' WHEN 2 THEN 'Tue' WHEN 3 THEN 'Wed' WHEN 4 THEN 'Thu'
                WHEN 5 THEN 'Fri' WHEN 6 THEN 'Sat' WHEN 7 THEN 'Sun'
            END as day_name,
            {self.METRICS}
        FROM `{self.table_ref}`
        WHERE DayOfWeek IS NOT NULL
        GROUP BY DayOfWeek
        ORDER BY DayOfWeek
        """, "day of week analysis")

    def query_departure_hour(self) -> pd.DataFrame:
        """Query: How delays build up over the day (scheduled departure hour)"""
        return self._run(f"""
        SELECT
            CAST(FLOOR(CRSDepTime / 100) AS INTEGER) as departure_hour,
            {self.METRICS}
        FROM `{self.table_ref}`
        WHERE CRSDepTime >= 0 AND CRSDepTime < 2400
        GROUP BY 1
        ORDER BY 1
        """, "departure hours")

    def query_cancellation_analysis(self) -> pd.DataFrame:
        """
        Query: Cancellations by reason, per year

        Only cancellations that carry a reason code. BTS started recording the
        code in June 2003, so earlier cancellations cannot be attributed.
        """
        return self._run(f"""
        SELECT
            Year,
            CancellationCode,
            CASE CancellationCode
                WHEN 'A' THEN 'Carrier'
                WHEN 'B' THEN 'Weather'
                WHEN 'C' THEN 'National Air System'
                WHEN 'D' THEN 'Security'
            END as cancellation_reason,
            COUNT(*) as cancellation_count
        FROM `{self.table_ref}`
        WHERE Cancelled = 1 AND CancellationCode IN ('A', 'B', 'C', 'D')
        GROUP BY Year, CancellationCode
        ORDER BY Year, CancellationCode
        """, "cancellation analysis")

    @staticmethod
    def _bars(ax, labels, values, title, ylabel="", horizontal=False):
        if horizontal:
            ax.barh([str(x) for x in labels], values, color=SERIES[0], height=0.65)
            ax.invert_yaxis()
            ax.set_xlabel(ylabel)
            ax.grid(True, axis="x")
            ax.grid(False, axis="y")
        else:
            ax.bar(labels, values, color=SERIES[0], width=0.65)
            ax.set_ylabel(ylabel)
            ax.grid(True, axis="y")
            ax.grid(False, axis="x")
        ax.set_title(title, loc="left", fontweight="bold")

    @staticmethod
    def _line(ax, x, y, title, ylabel):
        ax.plot(x, y, color=SERIES[0], linewidth=2, marker="o", markersize=4)
        ax.set_title(title, loc="left", fontweight="bold")
        ax.set_ylabel(ylabel)
        ax.set_ylim(bottom=0)

    @staticmethod
    def _stacked_share(ax, frame, title):
        """frame: one column per category, one row per year, any unit"""
        share = frame.div(frame.sum(axis=1), axis=0) * 100
        bottom = pd.Series(0.0, index=share.index)
        for color, column in zip(SERIES, share.columns):
            ax.bar(share.index, share[column], bottom=bottom, color=color, width=0.75,
                   edgecolor="white", linewidth=0.8, label=column)
            bottom += share[column]
        ax.set_title(title, loc="left", fontweight="bold")
        ax.set_ylabel("Share (%)")
        ax.set_ylim(0, 100)
        ax.grid(False, axis="x")
        ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.1), ncol=len(share.columns), frameon=False)

    @staticmethod
    def _save(fig, output_path):
        fig.tight_layout()
        fig.savefig(output_path, dpi=160, bbox_inches="tight")
        plt.close(fig)
        logger.info(f"Plot saved to {output_path}")

    def plot_delays_by_year(self, df: pd.DataFrame, output_path: str = "delays_by_year.png"):
        """Plot delay trends by year"""
        if df.empty:
            logger.warning("No data to plot for delays by year")
            return

        fig = plt.figure(figsize=(14, 13))
        grid = fig.add_gridspec(3, 2)

        ax = fig.add_subplot(grid[0, 0])
        for color, column, label in ((SERIES[0], "avg_departure_delay", "Departure"),
                                     (SERIES[1], "avg_arrival_delay", "Arrival")):
            ax.plot(df["Year"], df[column], color=color, linewidth=2, marker="o", markersize=4, label=label)
        ax.set_title("Average delay per flight", loc="left", fontweight="bold")
        ax.set_ylabel("Minutes")
        ax.legend(frameon=False)

        self._line(fig.add_subplot(grid[0, 1]), df["Year"], df["delay_rate_15min"],
                   "Departures delayed 15 minutes or more", "% of departures")
        first = df["Year"].min()
        self._bars(fig.add_subplot(grid[1, 0]), df["Year"], df["total_flights"] / 1e6,
                   f"Scheduled flights per year ({first} starts in October)" if first == 1987
                   else "Scheduled flights per year", "Million")
        self._line(fig.add_subplot(grid[1, 1]), df["Year"], df["cancellation_rate"],
                   "Cancellation rate", "% of scheduled flights")

        causes = df[df["Year"] >= 2004].set_index("Year")[
            ["carrier_delay_minutes", "weather_delay_minutes", "nas_delay_minutes",
             "security_delay_minutes", "late_aircraft_delay_minutes"]]
        causes.columns = ["Carrier", "Weather", "National Air System", "Security", "Late aircraft"]
        if not causes.empty:
            self._stacked_share(fig.add_subplot(grid[2, :]), causes,
                                "Delay minutes by cause (flights arriving 15+ minutes late)")
        self._save(fig, output_path)

    def _plot_ranking(self, df, label_column, title, output_path):
        """Four metrics for the same ordered list of airlines or routes"""
        if df.empty:
            logger.warning(f"No data to plot for {title}")
            return
        top = df.head(15)
        fig, axes = plt.subplots(2, 2, figsize=(14, 11))
        for ax, (column, name, unit, scale) in zip(axes.flat, (
            ("total_flights", "Flights", "Million", 1e-6),
            ("delay_rate_15min", "Departures delayed 15+ minutes", "%", 1),
            ("cancellation_rate", "Cancellation rate", "%", 1),
            ("avg_departure_delay", "Average departure delay", "Minutes", 1),
        )):
            self._bars(ax, top[label_column], top[column] * scale, name, unit, horizontal=True)
        fig.suptitle(title, x=0.01, ha="left", fontsize=15, fontweight="bold")
        self._save(fig, output_path)

    def plot_top_airlines(self, df: pd.DataFrame, output_path: str = "top_airlines.png"):
        """Plot top airlines analysis"""
        self._plot_ranking(df, "Reporting_Airline", "15 largest airlines, ordered by number of flights", output_path)

    def plot_top_routes(self, df: pd.DataFrame, output_path: str = "top_routes.png"):
        """Plot top routes analysis"""
        self._plot_ranking(df, "route", "15 busiest routes, ordered by number of flights", output_path)

    def _plot_cycle(self, df, labels, title, output_path):
        """Volume and reliability over a repeating cycle (months, weekdays, hours)"""
        if df.empty:
            logger.warning(f"No data to plot for {title}")
            return
        fig, axes = plt.subplots(2, 2, figsize=(14, 9))
        for ax, (column, name, unit) in zip(axes.flat, (
            ("flights_per_day", "Flights per day", "Flights"),
            ("delay_rate_15min", "Departures delayed 15+ minutes", "%"),
            ("cancellation_rate", "Cancellation rate", "%"),
            ("avg_departure_delay", "Average departure delay", "Minutes"),
        )):
            self._bars(ax, labels, df[column], name, unit)
        fig.suptitle(title, x=0.01, ha="left", fontsize=15, fontweight="bold")
        self._save(fig, output_path)

    def plot_monthly_trends(self, df: pd.DataFrame, output_path: str = "monthly_trends.png"):
        """Plot monthly trends"""
        if df.empty:
            return
        names = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
        self._plot_cycle(df, [names[int(m) - 1] for m in df["Month"]], "By month", output_path)

    def plot_day_of_week_analysis(self, df: pd.DataFrame, output_path: str = "day_of_week.png"):
        """Plot day of week analysis"""
        if df.empty:
            return
        self._plot_cycle(df, df["day_name"], "By day of week", output_path)

    def plot_departure_hour(self, df: pd.DataFrame, output_path: str = "departure_hour.png"):
        """Plot how delays build up over the day"""
        if df.empty:
            return
        self._plot_cycle(df, df["departure_hour"].astype(int), "By scheduled departure hour", output_path)

    def plot_cancellation_analysis(self, df: pd.DataFrame, output_path: str = "cancellation_analysis.png"):
        """Plot cancellation analysis"""
        if df.empty:
            logger.warning("No data to plot for cancellation analysis")
            return

        order = ["Carrier", "Weather", "National Air System", "Security"]
        total = df.groupby("cancellation_reason")["cancellation_count"].sum().reindex(order).fillna(0)
        by_year = df.pivot_table(index="Year", columns="cancellation_reason", values="cancellation_count",
                                 aggfunc="sum").reindex(columns=order).fillna(0)
        by_year = by_year[by_year.index >= 2004]

        fig = plt.figure(figsize=(14, 9))
        grid = fig.add_gridspec(2, 1, height_ratios=[1, 1.6])
        ax = fig.add_subplot(grid[0])
        self._bars(ax, total.index, total / 1e6, f"Coded cancellations by reason, since June 2003",
                   "Million", horizontal=True)
        for i, value in enumerate(total):
            ax.annotate(f"{100 * value / total.sum():.1f}%", (value / 1e6, i), xytext=(4, 0),
                        textcoords="offset points", va="center")
        ax.margins(x=0.1)
        if not by_year.empty:
            self._stacked_share(fig.add_subplot(grid[1]), by_year, "Reason mix per year")
        self._save(fig, output_path)

    def generate_all_visualizations(self, output_dir: str = "analytics/output") -> Dict[str, Any]:
        """
        Generate all analytics queries and visualizations
        
        Args:
            output_dir: Output directory for visualizations
            
        Returns:
            Dictionary with summary statistics
        """
        import os
        os.makedirs(output_dir, exist_ok=True)
        
        logger.info("="*60)
        logger.info("Starting Flight Analytics and Visualization")
        logger.info("="*60)
        
        # Get table info
        table_info = self.get_table_info()
        
        # Run queries
        logger.info("\n1. Querying delays by year...")
        delays_by_year = self.query_delays_by_year()
        
        logger.info("2. Querying top airlines...")
        top_airlines = self.query_top_airlines_by_delays()
        
        logger.info("3. Querying top routes...")
        top_routes = self.query_top_routes()
        
        logger.info("4. Querying monthly trends...")
        monthly_trends = self.query_monthly_trends()
        
        logger.info("5. Querying day of week analysis...")
        day_of_week = self.query_day_of_week_analysis()
        departure_hour = self.query_departure_hour()
        
        logger.info("6. Querying cancellation analysis...")
        cancellation_analysis = self.query_cancellation_analysis()
        
        # Generate visualizations
        logger.info("\nGenerating visualizations...")
        self.plot_delays_by_year(delays_by_year, f"{output_dir}/delays_by_year.png")
        self.plot_top_airlines(top_airlines, f"{output_dir}/top_airlines.png")
        self.plot_top_routes(top_routes, f"{output_dir}/top_routes.png")
        self.plot_monthly_trends(monthly_trends, f"{output_dir}/monthly_trends.png")
        self.plot_day_of_week_analysis(day_of_week, f"{output_dir}/day_of_week.png")
        self.plot_cancellation_analysis(cancellation_analysis, f"{output_dir}/cancellation_analysis.png")
        self.plot_departure_hour(departure_hour, f"{output_dir}/departure_hour.png")
        
        # Save data to CSV for further analysis
        logger.info("\nSaving query results to CSV...")
        delays_by_year.to_csv(f"{output_dir}/delays_by_year.csv", index=False)
        top_airlines.to_csv(f"{output_dir}/top_airlines.csv", index=False)
        top_routes.to_csv(f"{output_dir}/top_routes.csv", index=False)
        monthly_trends.to_csv(f"{output_dir}/monthly_trends.csv", index=False)
        day_of_week.to_csv(f"{output_dir}/day_of_week.csv", index=False)
        cancellation_analysis.to_csv(f"{output_dir}/cancellation_analysis.csv", index=False)
        departure_hour.to_csv(f"{output_dir}/departure_hour.csv", index=False)
        pd.DataFrame([table_info]).to_csv(f"{output_dir}/table_info.csv", index=False)
        
        # Create summary
        summary = {
            "table_info": table_info,
            "total_visualizations": 7,
            "output_directory": output_dir,
            "generation_time": datetime.now().isoformat()
        }
        
        logger.info("\n" + "="*60)
        logger.info("Analytics and Visualization Complete!")
        logger.info("="*60)
        logger.info(f"Output directory: {output_dir}")
        logger.info(f"Total visualizations: 7")
        logger.info(f"Table rows analyzed: {table_info.get('total_rows', 'N/A'):,}")
        logger.info("="*60)
        
        return summary


def main():
    """Main execution function"""
    parser = argparse.ArgumentParser(description='Flight Analytics and Visualization')
    parser.add_argument('--project-id', default=os.environ.get("GCP_PROJECT_ID"),
                        required=not os.environ.get("GCP_PROJECT_ID"), help='GCP project ID')
    parser.add_argument('--dataset-id', default='aero_dataset',
                        help='BigQuery dataset ID')
    parser.add_argument('--table-id', default='flights_raw',
                        help='BigQuery table ID')
    parser.add_argument('--output-dir', default='analytics/output',
                        help='Output directory for visualizations')
    
    args = parser.parse_args()
    
    logger.info("="*60)
    logger.info("Flight Analytics and Visualization Script")
    logger.info("Based on load_historical_data.py")
    logger.info("="*60)
    logger.info(f"Project: {args.project_id}")
    logger.info(f"Dataset: {args.dataset_id}")
    logger.info(f"Table: {args.table_id}")
    logger.info(f"Output Directory: {args.output_dir}")
    logger.info("="*60 + "\n")
    
    # Initialize analytics
    analytics = FlightAnalytics(
        project_id=args.project_id,
        dataset_id=args.dataset_id,
        table_id=args.table_id
    )
    
    # Generate all visualizations
    summary = analytics.generate_all_visualizations(output_dir=args.output_dir)
    
    logger.info("\nSummary:")
    logger.info(f"  Table Info: {summary.get('table_info', {})}")
    logger.info(f"  Visualizations Created: {summary.get('total_visualizations', 0)}")
    logger.info(f"  Output Directory: {summary.get('output_directory', '')}")


if __name__ == "__main__":
    main()
