forkline::interface! {
    pub struct Io {
        erased receipt: String,
    }
}

fn write(mut io: Io<'_>) {
    io.set_receipt(String::new()); // an `erased` key can only be removed
}

fn main() {}
