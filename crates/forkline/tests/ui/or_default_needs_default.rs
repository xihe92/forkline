#[derive(Clone)]
pub struct NoDefault;

forkline::interface! {
    pub struct Io {
        tentative value: NoDefault,
    }
}

fn touch(mut io: Io<'_>) {
    let _ = io.value_or_default();
}

fn main() {}
