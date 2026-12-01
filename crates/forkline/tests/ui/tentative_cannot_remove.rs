forkline::interface! {
    pub struct Io {
        tentative discount: i64,
    }
}

fn withdraw(mut io: Io<'_>) {
    io.unset_discount(); // only an `erased` key can be removed
}

fn main() {}
