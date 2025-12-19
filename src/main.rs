//! Data Scraper for LLM Training Data
//! 
//! Efficiently scrapes full content from news articles and BSE filing PDFs.

mod news;
mod pdf;

use clap::{Parser, Subcommand};
use anyhow::Result;
use tracing_subscriber;

#[derive(Parser)]
#[command(name = "data_scraper")]
#[command(about = "Scrape full content for LLM training data")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Scrape full article content from news URLs
    News {
        /// Input JSONL file with news records
        #[arg(short, long, default_value = "../output/news.jsonl")]
        input: String,
        
        /// Output JSONL file
        #[arg(short, long, default_value = "../output/news_enriched.jsonl")]
        output: String,
        
        /// Limit number of records to process (0 = all)
        #[arg(short, long, default_value = "0")]
        limit: usize,
        
        /// Number of concurrent workers
        #[arg(short, long, default_value = "5")]
        workers: usize,
    },
    
    /// Extract text from BSE filing PDFs
    Pdf {
        /// Input JSONL file with filing records
        #[arg(short, long, default_value = "../output/bse_filings.jsonl")]
        input: String,
        
        /// Output JSONL file
        #[arg(short, long, default_value = "../output/bse_filings_enriched.jsonl")]
        output: String,
        
        /// Limit number of records to process (0 = all)
        #[arg(short, long, default_value = "0")]
        limit: usize,
        
        /// Number of concurrent workers
        #[arg(short, long, default_value = "10")]
        workers: usize,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    
    let cli = Cli::parse();
    
    match cli.command {
        Commands::News { input, output, limit, workers } => {
            println!("📰 Scraping news articles...");
            println!("   Input: {}", input);
            println!("   Output: {}", output);
            println!("   Workers: {}", workers);
            news::scrape_news(&input, &output, limit, workers).await?;
        }
        Commands::Pdf { input, output, limit, workers } => {
            println!("📄 Extracting PDF content...");
            println!("   Input: {}", input);
            println!("   Output: {}", output);
            println!("   Workers: {}", workers);
            pdf::extract_pdfs(&input, &output, limit, workers).await?;
        }
    }
    
    Ok(())
}
