#[macro_export]
macro_rules! route {
    ($vis:vis $name:ident, $method:ident, $path:literal, {} $(,)?) => {
        $vis static $name: ::std::sync::LazyLock<$crate::Route<()>> = {
            const _: [usize; 0] = $crate::__route_indices($path, [], &mut [0; $path.len()]);
            ::std::sync::LazyLock::new(|| {
                $crate::Route::new($crate::Method::$method, $path, $crate::Codec {
                    decode: |_| Some(()),
                    encode: |_| ::std::vec![],
                }).expect("pattern validated by route!")
            })
        };
    };
    ($vis:vis $name:ident, $method:ident, $path:literal,
        $params:ident { $($field:ident: $ty:ty),+ $(,)? } $(,)?) => {
        $vis struct $params { $($vis $field: $ty),+ }

        $vis static $name: ::std::sync::LazyLock<$crate::Route<$params>> = {
            const FIELDS: &[&str] = &[$(stringify!($field)),+];
            const INDICES: [usize; FIELDS.len()] = $crate::__route_indices(
                $path, [$(stringify!($field)),+], &mut [0; $path.len()],
            );
            ::std::sync::LazyLock::new(|| {
                $crate::Route::new($crate::Method::$method, $path, $crate::Codec::<$params> {
                    decode: |values| {
                        let mut indices = INDICES.into_iter();
                        Some($params {
                            $($field: values.get(indices.next()?)?.parse().ok()?),+
                        })
                    },
                    encode: |params| {
                        let mut values = ::std::vec![::std::string::String::new(); FIELDS.len()];
                        let mut indices = INDICES.into_iter();
                        $(values[indices.next().expect("one index per field")] = params.$field.to_string();)+
                        values
                    },
                }).expect("pattern validated by route!")
            })
        };
    };
    ($($tokens:tt)*) => {
        $crate::__route!($crate, $($tokens)*);
    };
}
