use std::collections::HashMap;
use std::hash::Hash;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const WINDOW: Duration = Duration::from_secs(15 * 60);
const SWEEP_INTERVAL: Duration = Duration::from_secs(60);
const MAX_KEYS: usize = 4096;
const USER_LIMIT: usize = 10;
const IP_LIMIT: usize = 50;

#[derive(Default)]
pub struct LoginLimiter {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    next_id: u64,
    users: HashMap<String, Vec<Entry>>,
    addresses: HashMap<IpAddr, Vec<Entry>>,
    last_sweep: Option<Instant>,
}

#[derive(Clone, Copy)]
struct Entry {
    id: u64,
    failed_at: Option<Instant>,
}

impl Entry {
    fn is_active(&self, now: Instant) -> bool {
        self.failed_at
            .is_none_or(|at| now.saturating_duration_since(at) < WINDOW)
    }
}

pub struct LoginAttempt {
    limiter: Arc<LoginLimiter>,
    user: String,
    ip: IpAddr,
    id: u64,
    succeeded: bool,
}

impl LoginLimiter {
    /// Reserve a slot in both failure windows before starting an exchange.
    pub fn begin(self: &Arc<Self>, user: &str, ip: IpAddr) -> Option<LoginAttempt> {
        self.begin_at(user, ip, Instant::now())
    }

    fn begin_at(self: &Arc<Self>, user: &str, ip: IpAddr, now: Instant) -> Option<LoginAttempt> {
        let ip = ip.to_canonical();
        let mut state = self.state.lock().ok()?;
        if state
            .last_sweep
            .is_none_or(|last| now.saturating_duration_since(last) >= SWEEP_INTERVAL)
        {
            sweep(&mut state.users, now);
            sweep(&mut state.addresses, now);
            state.last_sweep = Some(now);
        }
        if !has_room(&mut state.users, user, USER_LIMIT, now)
            || !has_room(&mut state.addresses, &ip, IP_LIMIT, now)
        {
            return None;
        }
        let id = state.next_id;
        state.next_id = state.next_id.checked_add(1)?;
        let entry = Entry {
            id,
            failed_at: None,
        };
        state.users.entry(user.to_owned()).or_default().push(entry);
        state.addresses.entry(ip).or_default().push(entry);

        Some(LoginAttempt {
            limiter: Arc::clone(self),
            user: user.to_owned(),
            ip,
            id,
            succeeded: false,
        })
    }
}

fn sweep<K>(buckets: &mut HashMap<K, Vec<Entry>>, now: Instant) {
    buckets.retain(|_, entries| {
        entries.retain(|entry| entry.is_active(now));
        !entries.is_empty()
    });
}

fn has_room<K, Q>(buckets: &mut HashMap<K, Vec<Entry>>, key: &Q, limit: usize, now: Instant) -> bool
where
    K: Eq + Hash + std::borrow::Borrow<Q>,
    Q: Eq + Hash + ?Sized,
{
    if let Some(entries) = buckets.get_mut(key) {
        entries.retain(|entry| entry.is_active(now));
        entries.len() < limit
    } else {
        buckets.len() < MAX_KEYS
    }
}

fn complete<K, Q>(
    buckets: &mut HashMap<K, Vec<Entry>>,
    key: &Q,
    id: u64,
    failed_at: Option<Instant>,
) where
    K: Eq + Hash + std::borrow::Borrow<Q>,
    Q: Eq + Hash + ?Sized,
{
    let Some(entries) = buckets.get_mut(key) else {
        return;
    };
    if let Some(failed_at) = failed_at {
        if let Some(entry) = entries.iter_mut().find(|entry| entry.id == id) {
            entry.failed_at = Some(failed_at);
        }
    } else {
        entries.retain(|entry| entry.id != id);
        if entries.is_empty() {
            buckets.remove(key);
        }
    }
}

impl LoginAttempt {
    /// Release this reservation without counting it as a failure.
    pub fn succeed(mut self) {
        self.succeeded = true;
    }
}

impl Drop for LoginAttempt {
    fn drop(&mut self) {
        if let Ok(mut state) = self.limiter.state.lock() {
            let failed_at = (!self.succeeded).then(Instant::now);
            complete(&mut state.users, self.user.as_str(), self.id, failed_at);
            complete(&mut state.addresses, &self.ip, self.id, failed_at);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};

    #[test]
    fn limits_and_successes() {
        let limiter = Arc::new(LoginLimiter::default());
        let attempts: Vec<_> = (0..10)
            .map(|i| {
                limiter
                    .begin("u", IpAddr::V4(Ipv4Addr::new(10, 0, 0, i)))
                    .unwrap()
            })
            .collect();
        assert!(limiter
            .begin("u", IpAddr::V6(Ipv6Addr::LOCALHOST))
            .is_none());
        let mut attempts = attempts;
        attempts.pop().unwrap().succeed();
        assert!(limiter
            .begin("u", IpAddr::V6(Ipv6Addr::LOCALHOST))
            .is_some());
        let limiter = Arc::new(LoginLimiter::default());
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let attempts: Vec<_> = (0..50)
            .map(|i| limiter.begin(&i.to_string(), ip).unwrap())
            .collect();
        assert!(limiter.begin("extra", ip).is_none());
        drop(attempts);
    }

    #[test]
    fn expiration_and_blocked_retries() {
        let limiter = Arc::new(LoginLimiter::default());
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);
        for _ in 0..10 {
            drop(limiter.begin("u", ip).unwrap());
        }
        let now = Instant::now();
        assert!(limiter
            .begin_at("u", ip, now + WINDOW - Duration::from_secs(1))
            .is_none());
        assert!(limiter.begin_at("u", ip, now + WINDOW).is_some());
    }

    #[test]
    fn concurrent_reservations_are_bounded() {
        let limiter = Arc::new(LoginLimiter::default());
        let barrier = Arc::new(std::sync::Barrier::new(30));
        let threads: Vec<_> = (0..30)
            .map(|i| {
                let limiter = Arc::clone(&limiter);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    limiter.begin("u", IpAddr::V4(Ipv4Addr::new(10, 0, 0, i)))
                })
            })
            .collect();
        let attempts: Vec<_> = threads
            .into_iter()
            .filter_map(|t| t.join().unwrap())
            .collect();
        assert_eq!(attempts.len(), 10);
    }
    #[test]
    fn concurrent_ip_reservations_are_bounded() {
        let limiter = Arc::new(LoginLimiter::default());
        let barrier = Arc::new(std::sync::Barrier::new(60));
        let threads: Vec<_> = (0..60)
            .map(|i| {
                let limiter = Arc::clone(&limiter);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    limiter.begin(&i.to_string(), IpAddr::V4(Ipv4Addr::LOCALHOST))
                })
            })
            .collect();
        let attempts: Vec<_> = threads
            .into_iter()
            .filter_map(|thread| thread.join().unwrap())
            .collect();
        assert_eq!(attempts.len(), 50);
    }
}
