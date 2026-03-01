use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

fn exercice1() {
    let data: Vec<i32> = (1..=100).collect(); // [1, 2, ..., 100]

    // chunks() découpe le vecteur en tranches (slices) de taille N
    // On divise par 4 threads → chaque chunk fait 25 éléments
    let chunk_size = data.len() / 4;

    // thread::scope permet d'emprunter `data` sans move
    // car Rust garantit que tous les threads finissent avant la fin du scope
    let total: i32 = thread::scope(|s| {
        let handles: Vec<_> = data
            .chunks(chunk_size) // itérateur sur des &[i32] de taille 25
            .map(|chunk| {
                // Chaque thread reçoit un slice (emprunt) du vecteur
                s.spawn(|| {
                    let sum: i32 = chunk.iter().sum();
                    println!(
                        "Thread calcule la somme de [{}..={}] → {sum}",
                        chunk[0],
                        chunk[chunk.len() - 1]
                    );
                    sum
                })
            })
            .collect();

        // join() récupère le résultat de chaque thread
        handles.into_iter().map(|h| h.join().unwrap()).sum()
    });

    println!("\nSomme totale : {total}");
    // Vérification : 1+2+...+100 = 100*101/2 = 5050
    println!("Attendu : {}", 100 * 101 / 2);
}

fn main() {
    exercice1();

    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        for _ in 0..10 {
            let val = rand::random::<i32>();
            tx.send(val).unwrap();
            // thread::sleep(Duration::from_secs(1));
        }
    });

    for val in rx { println!("{val}"); }

    println!("\n{}", "-".repeat(40));

    // --- Exercice 3 : Mutex vs Atomic ---
    let nb_threads = 10;
    let nb_increments = 1_000_000;

    // Version Mutex : chaque thread verrouille, incrémente, déverrouille
    let counter = Arc::new(Mutex::new(0u64));
    let start = Instant::now();

    let handles: Vec<_> = (0..nb_threads)
        .map(|_| {
            let counter = Arc::clone(&counter);
            thread::spawn(move || {
                for _ in 0..nb_increments {
                    *counter.lock().unwrap() += 1;
                }
            })
        })
        .collect();

    for h in handles {
        h.join().unwrap();
    }
    let mutex_time = start.elapsed();
    println!(
        "Mutex   → {} en {:?}",
        counter.lock().unwrap(),
        mutex_time
    );

    // Version Atomic : pas de verrou, opération atomique du CPU
    let counter = Arc::new(AtomicU64::new(0));
    let start = Instant::now();

    let handles: Vec<_> = (0..nb_threads)
        .map(|_| {
            let counter = Arc::clone(&counter);
            thread::spawn(move || {
                for _ in 0..nb_increments {
                    // fetch_add fait +1 de manière atomique (pas de lock)
                    counter.fetch_add(1, Ordering::Relaxed);
                }
            })
        })
        .collect();

    for h in handles {
        h.join().unwrap();
    }
    let atomic_time = start.elapsed();
    println!(
        "Atomic  → {} en {:?}",
        counter.load(Ordering::Relaxed),
        atomic_time
    );

    // Comparaison
    let ratio = mutex_time.as_nanos() as f64 / atomic_time.as_nanos() as f64;
    println!("\nMutex est {ratio:.1}x plus lent que Atomic");
}
