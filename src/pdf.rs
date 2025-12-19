//! PDF extraction module
//! 
//! Downloads and extracts text from BSE filing PDFs

use anyhow::{Context, Result};
use futures::stream::{self, StreamExt};
use indicatif::{ProgressBar, ProgressStyle};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

#[derive(Debug, Deserialize, Serialize)]
pub struct FilingRecord {
    pub symbol: String,
    #[serde(rename = "companyName")]
    pub company_name: String,
    pub date: String,
    pub title: String,
    pub category: String,
    pub content: String,
    #[serde(rename = "sourceUrl")]
    pub source_url: String,
    #[serde(rename = "scrapedAt")]
    pub scraped_at: String,
}

/// Extract text from PDF bytes (with panic protection)
fn extract_pdf_text(pdf_bytes: &[u8]) -> Option<String> {
    // Use catch_unwind to handle panics from corrupted PDFs
    let result = std::panic::catch_unwind(|| {
        pdf_extract::extract_text_from_mem(pdf_bytes)
    });
    
    match result {
        Ok(Ok(text)) => {
            // Clean up the extracted text
            let cleaned: String = text
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
                .chars()
                .filter(|c| c.is_ascii() || c.is_alphanumeric() || c.is_whitespace())
                .collect();
            
            if cleaned.len() > 50 {
                Some(cleaned)
            } else {
                None
            }
        }
        Ok(Err(_)) => None,  // PDF parsing error
        Err(_) => None,       // Panic caught
    }
}

pub async fn extract_pdfs(input: &str, output: &str, limit: usize, workers: usize) -> Result<()> {
    // Read input records
    let file = File::open(input).context("Failed to open input file")?;
    let reader = BufReader::new(file);
    
    let mut records: Vec<FilingRecord> = Vec::new();
    for line in reader.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        if let Ok(record) = serde_json::from_str::<FilingRecord>(&line) {
            // Only process records with empty content and valid PDF URLs
            if record.content.is_empty() && 
               (record.source_url.ends_with(".pdf") || record.source_url.contains(".pdf")) {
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
    
    println!("   Found {} PDF records to process", total);
    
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
    
    // HTTP client with longer timeout for PDFs
    let client = Client::builder()
        .timeout(Duration::from_secs(60))
        .user_agent("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36")
        .build()?;
    
    let semaphore = Arc::new(Semaphore::new(workers));
    let client = Arc::new(client);
    let pb = Arc::new(pb);
    
    // Process records concurrently
    let results: Vec<FilingRecord> = stream::iter(records)
        .map(|record| {
            let client = Arc::clone(&client);
            let semaphore = Arc::clone(&semaphore);
            let pb = Arc::clone(&pb);
            
            async move {
                let _permit = semaphore.acquire().await.unwrap();
                
                // Rate limiting delay
                tokio::time::sleep(Duration::from_millis(200)).await;
                
                let mut record = record;
                
                // Download PDF
                match client.get(&record.source_url).send().await {
                    Ok(response) => {
                        if response.status().is_success() {
                            if let Ok(bytes) = response.bytes().await {
                                if let Some(text) = extract_pdf_text(&bytes) {
                                    record.content = text;
                                }
                            }
                        }
                    }
                    Err(e) => {
                        tracing::warn!("Failed to download {}: {}", record.source_url, e);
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
    println!("   Successfully extracted {} / {} PDFs", enriched, total);
    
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
