use loom::*;

use std::fs::remove_dir_all;
use std::path::Path;
use std::sync::mpsc::{channel, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use rand::prelude::*;
use rand_chacha::ChaCha8Rng;
use rand_distr::{Distribution, Exp};

fn print_stats(data: &[u64]) {
	let mut data: Vec<_> = data.into();
	data.sort();
	println!("p5: {:?}", percentile(&data, 0.05));
	println!("p10: {:?}", percentile(&data, 0.10));
	println!("p20: {:?}", percentile(&data, 0.20));
	println!("p50: {:?}", percentile(&data, 0.5));
	println!("p75: {:?}", percentile(&data, 0.75));
	println!("p99: {:?}", percentile(&data, 0.99));
	println!("p999: {:?}", percentile(&data, 0.999));
	println!("p9999: {:?}", percentile(&data, 0.9999));
	println!("p99999: {:?}", percentile(&data, 0.99999));

	let count = data.len();
	let sum = data.iter().sum::<u64>();
	let min = data[0];
	let max = data.last().unwrap();

	println!("Count: {count}");
	println!("Sum: {sum}");
	println!("Min: {min}");
	println!("Max: {max}");
}

fn percentile(data: &[u64], tile: f64) -> (usize, u64) {
	let idx = (data.len() as f64 * tile) as usize;
	(idx, data[idx])
}

/*
 * Generates 1M u64 with exp distributions
 */
fn generate_data(count: usize) -> Vec<u64> {
	let exp = Exp::new(10.0).unwrap();
	let mut rng = ChaCha8Rng::seed_from_u64(2);
	let mut data: Vec<u64> = Vec::new();
	for _ in 0..count {
		data.push((exp.sample(&mut rng) * 1000f64).floor() as u64);
	}
	data
}

/*
 * A record in this usage example only has one relevant u64 value.
 * It is stored as a 64-byte array with the first 8 bytes as a magic number
 * (12345) then bytes at [8..16] being the actual relevant value.
 */
struct Record {
	value: u64,
}

impl Record {
	fn as_bytes(&self) -> [u8; 64] {
		let magic = 12345u64;
		let mut bytes = [0u8; 64];
		bytes[0..8].copy_from_slice(&magic.to_be_bytes());
		bytes[8..16].copy_from_slice(&self.value.to_be_bytes());
		bytes
	}

	//fn from_bytes(bytes: [u8; 64]) -> Self {
	//	let magic = u64::from_be_bytes(bytes[0..8].try_into().unwrap());
	//	assert_eq!(magic, 12345);

	//	let value = u64::from_be_bytes(bytes[8..16].try_into().unwrap());
	//	Record { value }
	//}

	fn field_func(bytes: &[u8]) -> u64 {
		let magic = u64::from_be_bytes(bytes[0..8].try_into().unwrap());
		assert_eq!(magic, 12345);

		let value = u64::from_be_bytes(bytes[8..16].try_into().unwrap());
		value
	}
}

fn raw_scan(reader: &PartitionsReader, s: u64, p: u64, ts: (u64, u64)) {
	let mut ctx = reader.indexed_query_ctx(&[(s, p)]).unwrap();

	let mut count = 0;

	raw_scan_u64(
		s,
		p,
		ts.0,
		ts.1,
		Record::field_func,
		u64::MIN,
		u64::MAX,
		|_ts, _x, _| {
			count += 1;
		},
		&mut ctx,
	);
	println!("Raw Scan touched {} items.", count);
}

fn indexed_scan(
	reader: &PartitionsReader,
	s: u64,
	p: u64,
	index_id: u64,
	ts: (u64, u64),
) {
	let mut ctx = reader.indexed_query_ctx(&[(s, p)]).unwrap();
	let mut count = 0;
	indexed_range_scan_u64(
		s,
		p,
		ts.0,
		ts.1,
		index_id,
		u64::MIN,
		u64::MAX,
		|_ts, _x, _| {
			count += 1;
		},
		&mut ctx,
	);
	println!("Indexed scan touched {} items.", count);
}

fn indexed_aggregate(
	reader: &PartitionsReader,
	s: u64,
	p: u64,
	index_id: u64,
	ts: (u64, u64),
) {
	let mut ctx = reader.indexed_query_ctx(&[(s, p)]).unwrap();
	let agg = indexed_aggregation_u64(s, p, ts.0, ts.1, index_id, &mut ctx);
	println!("Agg: {:?}", agg);
}

fn query_worker(
	reader: PartitionsReader,
	rx: Receiver<(u64, u64)>,
	query_kind: QueryKind,
	s: u64,
	p: u64,
	i: u64,
) {
	while let Ok(time_range) = rx.recv() {
		match query_kind {
			QueryKind::None => break,
			QueryKind::RawScan => raw_scan(&reader, s, p, time_range),
			QueryKind::IndexedScan => {
				indexed_scan(&reader, s, p, i, time_range)
			}
			QueryKind::IndexedAggregate => {
				indexed_aggregate(&reader, s, p, i, time_range)
			}
		}
	}
	println!("Exiting query worker");
}

#[allow(unused)]
enum QueryKind {
	None,
	RawScan,
	IndexedScan,
	IndexedAggregate,
}

fn main() {
	let loom_path = Path::new("/nvme/data/tmp/can_delete/loom-lib-bench");
	let raw_data_sz = 1_000_000;
	let n_sources = 2;
	let duration = Duration::from_secs(30);
	let query_kind = QueryKind::IndexedAggregate;

	if Path::exists(loom_path) {
		if let Err(e) = remove_dir_all(loom_path) {
			println!("{:?}", e);
		}
	}

	/*
	 * Generate records
	 */
	let raw_data = generate_data(raw_data_sz);
	print_stats(&raw_data);

	let records: Vec<_> = raw_data
		.iter()
		.copied()
		.map(|value| Record { value })
		.collect();
	let to_write: Vec<_> = records.iter().map(|x| x.as_bytes()).collect();

	/*
	 * Initialize loom
	 */
	let mut loom = Partitions::new(loom_path.into());
	let reader = loom.reader();

	/*
	 * Register sources and one index for every source.
	 * Put all sources in partition 0.
	 * The index_ids vector contains the index id for that source
	 */
	let partition = 0;
	let mut index_ids = Vec::new();
	for source in 0..n_sources {
		let source = source as u64;
		loom.define_source(source, partition);
		let index_id = loom.define_range_index_u64(
			source,
			0,
			Record::field_func,
			0,
			500,
			10,
		);
		index_ids.push(index_id);
	}

	/*
	 * Launch the query worker. We are only querying for source 0 at
	 * partition 0 with index_id at index_ids[0].
	 */
	let (tx, rx) = channel();
	let handle = thread::spawn(move || {
		query_worker(reader, rx, query_kind, 0, 0, index_ids[0]);
	});

	/*
	 * Ingest data.
	 * Keep track of min and max timetsamps so that we can send it to
	 * querier.
	 */
	let now = Instant::now();
	let mut last_query = now;
	let mut counter = 0;
	while now.elapsed() < duration {
		let mut ts_low = 0;
		let mut ts_high = 0;
		for data in to_write.iter() {
			for src in 0..n_sources {
				let src = src as u64;
				let (_addr, ts) = loom.push(src, 0, data);
				if ts_low == 0 {
					ts_low = ts;
				}
				ts_high = ts;
				counter += 1;
			}
		}

		/*
		 * TODO: There's a bug here when the iteration reaches the very
		 * beginning of the source. For now, we trigger queries s.t.
		 * they don't reach that point
		 */
		if now.elapsed() > Duration::from_secs(10) &&
			last_query.elapsed() > Duration::from_secs(5) {
			println!("QUERYING");
			loom.sync(0, 0);
			tx.send((ts_low, ts_high)).unwrap();
			last_query = Instant::now();
		}
	}
	let elapsed = now.elapsed().as_secs_f64();
	println!("Counter: {counter}");
	let rps = counter as f64 / elapsed;
	println!("Records per second: {rps} rps");

	/*
	 * quit the query worker
	 */
	drop(tx);
	if let Err(e) = handle.join() {
		println!("{:?}", e);
	}

	/*
	 * Clean up
	 */
	if let Err(e) = remove_dir_all(loom_path) {
		println!("{:?}", e);
	}
}
