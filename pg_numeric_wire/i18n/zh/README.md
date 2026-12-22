# 十进制数的二进制编解码

在 PostgreSQL 的二进制数值格式与十进制系数之间转换。只读写字段内容，长度前缀由调用方处理。常用整数系数直接在栈上分组，解码借用输入，超出整数范围时才构造十进制字符串。

## 用法

```rust
use pg_numeric_wire::Numeric;

fn main() {
  let mut buf = Vec::new();
  Numeric::write_i128(&mut buf, -12345, 2).unwrap();
  assert_eq!(Numeric::decode(&buf).unwrap(), Numeric::Small(-12345, 2));
  buf.clear();
  Numeric::write_coefficient(&mut buf, "123", -2).unwrap();
  assert_eq!(Numeric::decode(&buf).unwrap(), Numeric::Small(12300, 0));
}
```

系数乘以十的负标度次幂得到实际数值。`write_i128` 接受非负标度，`write_coefficient` 接受带可选正负号的十进制整数字符串，也支持负标度。`Special::write` 写入非数或正负无穷。写入追加到现有缓冲区，参数无效时保留原内容。

`Numeric::decode` 校验整段数据，返回整数系数和标度、精确的小数文本或特殊值。显示标度最多为 16383，权重为有符号短整数，分组数量为无符号短整数。多余字节、非法分组和超出显示精度的非零数字都会报错。
