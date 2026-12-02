forkline::interface! {
    pub struct Io {
        tentative discount: i64,
    }
}

fn withdraw(mut io: Io<'_>) {
    io.erase_discount(); // only an `erased` key can be erased
}

fn main() {}
