//! 领域枚举的整数编码：线上与存储只认整数，领域里只有枚举。

/// 定义一个带 `from_wire` / `wire` 的领域枚举；第一个成员是默认值。
#[macro_export]
macro_rules! wire_enum {
    ($(#[$meta:meta])* $name:ident { $($(#[$vmeta:meta])* $variant:ident = $code:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum $name {
            #[default]
            $($(#[$vmeta])* $variant),+
        }

        impl $name {
            /// 线上的取值；不认识的值返回 `None`。
            pub fn from_wire(value: i32) -> Option<Self> {
                match value {
                    $($code => Some(Self::$variant),)+
                    _ => None,
                }
            }

            pub fn wire(self) -> i32 {
                match self {
                    $(Self::$variant => $code),+
                }
            }
        }
    };
}
