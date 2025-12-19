//! News article scraper module
//! 
//! Scrapes full article content from news URLs (Economic Times, Moneycontrol, etc.)

use anyhow::{Context, Result};
use futures::stream::{self, StreamExt};
use indicatif::{ProgressBar, ProgressStyle};
use reqwest::Client;
use scraper::{Html, Selector};
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

#[derive(Debug, Deserialize, Serialize)]
pub struct NewsRecord {
    pub symbol: String,
    pub date: String,
    pub title: String,
    pub summary: String,
    pub content: String,
    pub category: String,
    #[serde(rename = "sourceUrl")]
    pub source_url: String,
    #[serde(rename = "scrapedAt")]
    pub scraped_at: String,
}

/// Extract article content based on the domain
fn extract_article_content(html: &str, url: &str) -> Option<String> {
    let document = Html::parse_document(html);
    
    // Different selectors for different sites
    let selectors = if url.contains("economictimes.indiatimes.com") {
        vec![
            "div.artText",
            "div.article-content",
            "div.normal_text",
            "article",
        ]
    } else if url.contains("moneycontrol.com") {
        vec![
            "div.article_content",
            "div.content_wrapper",
            "article",
        ]
    } else if url.contains("livemint.com") {
        vec![
            "div.contentSec",
            "div.mainArea",
            "article",
        ]
    } else {
        // Generic selectors
        vec![
            "article",
            "main",
            "div.content",
            "div.article",
            "div.post-content",
        ]
    };
    
    for selector_str in selectors {
        if let Ok(selector) = Selector::parse(selector_str) {
            if let Some(element) = document.select(&selector).next() {
                let text: String = element
                    .text()
                    .collect::<Vec<_>>()
                    .join(" ")
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ");
                
                // Only return if we got meaningful content
                if text.len() > 100 {
                    return Some(text);
                }
            }
        }
    }
    
    None
}

pub async fn scrape_news(input: &str, output: &str, limit: usize, workers: usize) -> Result<()> {
    // Read input records
    let file = File::open(input).context("Failed to open input file")?;
    let reader = BufReader::new(file);
    
    let mut records: Vec<NewsRecord> = Vec::new();
    for line in reader.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        if let Ok(record) = serde_json::from_str::<NewsRecord>(&line) {
            // Only process records with empty content
            if record.content.is_empty() {
                records.push(record);
            }
        }
    }
    
    let total = if limit > 0 && limit < records.len() {
        records.truncate(limit);
        limit
    } else {
        records.len()
    };
    
    println!("   Found {} records to process", total);
    
    if total == 0 {
        println!("   No records need processing!");
        return Ok(());
    }
    
    // Setup progress bar
    let pb = ProgressBar::new(total as u64);
    pb.set_style(
        ProgressStyle::default_bar()
            .template("{spinner:.green} [{elapsed_precise}] [{bar:40.cyan/blue}] {pos}/{len} ({eta})")?
            .progress_chars("#>-"),
    );
    
    // HTTP client with timeout
    let client = Client::builder()
        .timeout(Duration::from_secs(30))
        .user_agent("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36")
        .build()?;
    
    let semaphore = Arc::new(Semaphore::new(workers));
    let client = Arc::new(client);
    let pb = Arc::new(pb);
    
    // Process records concurrently
    let results: Vec<NewsRecord> = stream::iter(records)
        .map(|record| {
            let client = Arc::clone(&client);
            let semaphore = Arc::clone(&semaphore);
            let pb = Arc::clone(&pb);
            
            async move {
                let _permit = semaphore.acquire().await.unwrap();
                
                // Rate limiting delay
                tokio::time::sleep(Duration::from_millis(500)).await;
                
                let mut record = record;
                
                // Fetch the page
                match client.get(&record.source_url).send().await {
                    Ok(response) => {
                        if response.status().is_success() {
                            if let Ok(html) = response.text().await {
                                if let Some(content) = extract_article_content(&html, &record.source_url) {
                                    record.content = content;
                                }
                            }
                        }
                    }
                    Err(e) => {
                        tracing::warn!("Failed to fetch {}: {}", record.source_url, e);
                    }
                }
                
                pb.inc(1);
                record
            }
        })
        .buffer_unordered(workers)
        .collect()
        .await;
    
    pb.finish_with_message("Done!");
    
    // Count successes
    let enriched = results.iter().filter(|r| !r.content.is_empty()).count();
    println!("   Successfully enriched {} / {} records", enriched, total);
    
    // Write output
    let out_file = File::create(output).context("Failed to create output file")?;
    let mut writer = BufWriter::new(out_file);
    
    for record in &results {
        let json = serde_json::to_string(record)?;
        writeln!(writer, "{}", json)?;
    }
    
    writer.flush()?;
    println!("   Output written to {}", output);
    
    Ok(())
}
