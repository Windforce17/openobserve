// Copyright 2026 OpenObserve Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

use std::{
    ops::ControlFlow,
    sync::{Arc, LazyLock as Lazy},
};

use datafusion::{
    arrow::{
        array::{ArrayRef, BooleanArray},
        datatypes::DataType,
    },
    common::cast::{as_large_string_array, as_string_array, as_string_view_array},
    error::{DataFusionError, Result},
    logical_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
        Volatility,
    },
    scalar::ScalarValue,
    sql::sqlparser::parser::ParserError,
};

/// Implementation of str_match
pub static STR_MATCH_UDF: Lazy<ScalarUDF> = Lazy::new(|| ScalarUDF::from(StrMatchUdf::new()));

/// Implementation of str_match_ignore_case
pub static STR_MATCH_IGNORE_CASE_UDF: Lazy<ScalarUDF> =
    Lazy::new(|| ScalarUDF::from(StrMatchIgnoreCaseUdf::new()));

/// Haystack types the implementation matches in place. Planning against one
/// of them keeps the column as it is; any other type is coerced to the first
/// entry, as the previous `exact(Utf8, Utf8)` signature did.
fn native_string_signature() -> Signature {
    Signature::one_of(
        [DataType::Utf8, DataType::Utf8View, DataType::LargeUtf8]
            .into_iter()
            .map(|haystack| TypeSignature::Exact(vec![haystack, DataType::Utf8]))
            .collect(),
        Volatility::Stable,
    )
}

#[derive(Debug, Clone, Hash, Eq, PartialEq)]
struct StrMatchUdf {
    signature: Signature,
}

impl StrMatchUdf {
    fn new() -> Self {
        Self {
            signature: native_string_signature(),
        }
    }
}

impl ScalarUDFImpl for StrMatchUdf {
    fn name(&self) -> &str {
        super::STR_MATCH_UDF_NAME
    }

    fn aliases(&self) -> &[String] {
        static ALIASES: Lazy<Vec<String>> =
            Lazy::new(|| vec![super::MATCH_FIELD_UDF_NAME.to_string()]);
        &ALIASES
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        str_match_impl(&args.args, false)
    }
}

#[derive(Debug, Clone, Hash, Eq, PartialEq)]
struct StrMatchIgnoreCaseUdf {
    signature: Signature,
}

impl StrMatchIgnoreCaseUdf {
    fn new() -> Self {
        Self {
            signature: native_string_signature(),
        }
    }
}

impl ScalarUDFImpl for StrMatchIgnoreCaseUdf {
    fn name(&self) -> &str {
        super::STR_MATCH_UDF_IGNORE_CASE_NAME
    }

    fn aliases(&self) -> &[String] {
        static ALIASES: Lazy<Vec<String>> =
            Lazy::new(|| vec![super::MATCH_FIELD_IGNORE_CASE_UDF_NAME.to_string()]);
        &ALIASES
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        str_match_impl(&args.args, true)
    }
}

fn str_match_impl(args: &[ColumnarValue], case_insensitive: bool) -> Result<ColumnarValue> {
    if args.len() != 2 {
        return Err(DataFusionError::SQL(
            Box::new(ParserError::ParserError(
                "str_match UDF expects two string".to_string(),
            )),
            None,
        ));
    }

    // A constant string haystack is matched as one row and stays a constant. It is not only a
    // literal in the SQL text: DataFusion evaluates `CASE` (and `COALESCE`, planned as one) to
    // its ELSE literal for a batch in which no row takes the WHEN branch, so
    // `str_match(coalesce(col, ''), 'x')` reaches here with a constant whenever a batch holds
    // only NULLs in `col`.
    let constant_haystack;
    let haystack = match &args[0] {
        ColumnarValue::Array(haystack) => haystack,
        ColumnarValue::Scalar(
            scalar @ (ScalarValue::Utf8(_) | ScalarValue::LargeUtf8(_) | ScalarValue::Utf8View(_)),
        ) => {
            constant_haystack = scalar.to_array_of_size(1)?;
            &constant_haystack
        }
        ColumnarValue::Scalar(_) => {
            return Err(DataFusionError::SQL(
                Box::new(ParserError::ParserError(
                    "Invalid argument types[haystack] to str_match function".to_string(),
                )),
                None,
            ));
        }
    };
    let ColumnarValue::Scalar(needle) = &args[1] else {
        return Err(DataFusionError::SQL(
            Box::new(ParserError::ParserError(
                "Invalid argument types[needle] to str_match function".to_string(),
            )),
            None,
        ));
    };
    let mut needle = match needle {
        ScalarValue::Utf8(v) => v,
        ScalarValue::Utf8View(v) => v,
        ScalarValue::LargeUtf8(v) => v,
        _ => {
            return Err(DataFusionError::SQL(
                Box::new(ParserError::ParserError(
                    "Invalid argument types[needle] to str_match function".to_string(),
                )),
                None,
            ));
        }
    }
    .as_ref()
    .ok_or_else(|| {
        DataFusionError::SQL(
            Box::new(ParserError::ParserError(
                "Invalid argument types[needle] to str_match function".to_string(),
            )),
            None,
        )
    })?
    .to_string();

    // pre-compute the needle
    if case_insensitive {
        needle.make_ascii_lowercase();
    };

    let mem_finder = memchr::memmem::Finder::new(needle.as_bytes());
    let folded = case_insensitive.then(|| FoldedNeedle::new(needle.as_bytes()));
    let folded = folded.as_ref();

    let array = match haystack.data_type() {
        DataType::Utf8 => match_strings(as_string_array(haystack)?.iter(), &mem_finder, folded),
        DataType::LargeUtf8 => {
            match_strings(as_large_string_array(haystack)?.iter(), &mem_finder, folded)
        }
        DataType::Utf8View => {
            match_strings(as_string_view_array(haystack)?.iter(), &mem_finder, folded)
        }
        data_type => {
            return Err(DataFusionError::Execution(format!(
                "str_match haystack must be Utf8, LargeUtf8 or Utf8View, got {data_type}"
            )));
        }
    };
    if matches!(args[0], ColumnarValue::Scalar(_)) {
        return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &array, 0,
        )?));
    }
    Ok(ColumnarValue::from(Arc::new(array) as ArrayRef))
}

/// `folded` is the needle of the case-insensitive match, `None` for the
/// case-sensitive one. `finder` searches for the same needle.
fn match_strings<'a>(
    haystacks: impl Iterator<Item = Option<&'a str>>,
    finder: &memchr::memmem::Finder<'_>,
    folded: Option<&FoldedNeedle<'_>>,
) -> BooleanArray {
    haystacks
        .map(|haystack| {
            haystack.map(|haystack| match folded {
                Some(folded) => match folded.find_in_place(haystack.as_bytes()) {
                    Some(found) => found,
                    None => finder.find(haystack.to_lowercase().as_bytes()).is_some(),
                },
                None => finder.find(haystack.as_bytes()).is_some(),
            })
        })
        .collect()
}

/// Positions of a row that [`FoldedNeedle::find_in_place`] examines per step.
const LANES: usize = 32;

/// The needle of `str_match_ignore_case`, ASCII-lowercased by the caller,
/// prepared once per batch to be searched for in the rows as they are.
///
/// The match is defined as `memmem(row.to_lowercase(), needle)`. For a row of
/// ASCII text `to_lowercase` changes nothing but the case of ASCII letters,
/// byte for byte, so the same answer comes from comparing the row itself with
/// the needle while ignoring the case of ASCII letters. That needs no copy of
/// the row. A row with other characters keeps the copy: their lowercase forms
/// can have another length and can even be ASCII (U+212A KELVIN SIGN becomes
/// `k`).
struct FoldedNeedle<'a> {
    needle: &'a [u8],
    ascii: bool,
    /// Offsets of the two needle bytes compared at every position before the
    /// whole needle is: the two that `memchr` ranks as the least frequent.
    index1: usize,
    index2: usize,
    byte1: u8,
    /// `0x20` when `byte1` is a letter, which makes `row_byte | case1 == byte1`
    /// hold for both of its cases. `0` otherwise.
    case1: u8,
    byte2: u8,
    case2: u8,
}

impl<'a> FoldedNeedle<'a> {
    fn new(needle: &'a [u8]) -> Self {
        let (index1, index2) = match memchr::arch::all::packedpair::Pair::new(needle) {
            Some(pair) => (usize::from(pair.index1()), usize::from(pair.index2())),
            // fewer than two bytes
            None => (0, 0),
        };
        let byte1 = needle.get(index1).copied().unwrap_or_default();
        let byte2 = needle.get(index2).copied().unwrap_or_default();
        let case_bit = |byte: u8| if byte.is_ascii_lowercase() { 0x20 } else { 0 };
        Self {
            needle,
            ascii: needle.is_ascii(),
            index1,
            index2,
            byte1,
            case1: case_bit(byte1),
            byte2,
            case2: case_bit(byte2),
        }
    }

    /// `Some(found)` when the row answers the match as it is, `None` when the
    /// answer needs its lowercased copy.
    fn find_in_place(&self, haystack: &[u8]) -> Option<bool> {
        let len = self.needle.len();
        if len == 0 {
            return Some(true);
        }
        // ASCII text does not contain a needle with a non-ASCII byte, and its
        // lowercase form is no longer than itself.
        if !self.ascii || haystack.len() < len {
            return haystack.is_ascii().then_some(false);
        }
        let positions = haystack.len() - len + 1;
        let first = &haystack[self.index1..self.index1 + positions];
        match self.search(
            haystack,
            first,
            &haystack[self.index2..self.index2 + positions],
        ) {
            ControlFlow::Break(answer) => answer,
            // No match, and `first` is ASCII. So is the row if the bytes
            // around `first` are.
            ControlFlow::Continue(()) => (haystack[..self.index1].is_ascii()
                && haystack[self.index1 + positions..].is_ascii())
            .then_some(false),
        }
    }

    /// Looks for the needle at every position of `haystack` that can hold it.
    /// `first` and `second` are the bytes that a needle at each of these
    /// positions has at `index1` and `index2`. Breaks with the answer of
    /// [`Self::find_in_place`], continues when there is no match and `first`
    /// is ASCII.
    fn search(&self, haystack: &[u8], first: &[u8], second: &[u8]) -> ControlFlow<Option<bool>> {
        // Bytes that positions without a match may compare before the row is
        // left to `memmem`, which is linear for every input. Without the
        // limit a needle like `0000000000000000` costs its length at every
        // position of a row full of shorter runs of `0`.
        let mut allowance = haystack.len() / 4 + 64;
        let (chunks1, rest) = first.as_chunks::<LANES>();
        let (chunks2, _) = second.as_chunks::<LANES>();
        for (chunk, (bytes1, bytes2)) in chunks1.iter().zip(chunks2).enumerate() {
            self.search_chunk(haystack, chunk * LANES, 0, bytes1, bytes2, &mut allowance)?;
        }
        if rest.is_empty() {
            return ControlFlow::Continue(());
        }
        if let (Some(bytes1), Some(bytes2)) =
            (first.last_chunk::<LANES>(), second.last_chunk::<LANES>())
        {
            // the positions left over, preceded by the last ones of the chunks
            return self.search_chunk(
                haystack,
                first.len() - LANES,
                LANES - rest.len(),
                bytes1,
                bytes2,
                &mut allowance,
            );
        }
        for (at, (byte1, byte2)) in first.iter().zip(second).enumerate() {
            if (byte1 | self.case1 == self.byte1) & (byte2 | self.case2 == self.byte2) {
                self.compare_at(haystack, at, &mut allowance)?;
            }
        }
        if first.is_ascii() {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(None)
        }
    }

    /// [`Self::search`] for the `LANES` positions from `start`, the first
    /// `searched` of which were searched before.
    #[inline(always)]
    fn search_chunk(
        &self,
        haystack: &[u8],
        start: usize,
        searched: usize,
        bytes1: &[u8; LANES],
        bytes2: &[u8; LANES],
        allowance: &mut usize,
    ) -> ControlFlow<Option<bool>> {
        // Per position: bit 0 when both bytes agree with the needle, bit 7
        // when the first of them is not ASCII. Two fixed-length loops without
        // a branch, which the compiler turns into a handful of vector
        // instructions.
        let mut flags = [0u8; LANES];
        for ((flag, byte1), byte2) in flags.iter_mut().zip(bytes1).zip(bytes2) {
            *flag = (u8::from(byte1 | self.case1 == self.byte1)
                & u8::from(byte2 | self.case2 == self.byte2))
                | (byte1 & 0x80);
        }
        flags[..searched].fill(0);
        if flags.iter().fold(0, |any, flag| any | flag) == 0 {
            return ControlFlow::Continue(());
        }
        let (words, _) = flags.as_chunks::<8>();
        let words = words.iter().map(|word| u64::from_le_bytes(*word));
        if words.clone().any(|word| word & 0x8080_8080_8080_8080 != 0) {
            return ControlFlow::Break(None);
        }
        for (index, mut word) in words.enumerate() {
            while word != 0 {
                let lane = index * 8 + (word.trailing_zeros() / 8) as usize;
                self.compare_at(haystack, start + lane, allowance)?;
                word &= word - 1;
            }
        }
        ControlFlow::Continue(())
    }

    /// Breaks with a match when the needle is at `at`, and with no answer
    /// when the row has no allowance left for the bytes compared in vain.
    fn compare_at(
        &self,
        haystack: &[u8],
        at: usize,
        allowance: &mut usize,
    ) -> ControlFlow<Option<bool>> {
        let Some(differing) = haystack[at..at + self.needle.len()]
            .iter()
            .zip(self.needle)
            .position(|(byte, lower)| byte.to_ascii_lowercase() != *lower)
        else {
            return ControlFlow::Break(Some(true));
        };
        match allowance.checked_sub(differing + 1) {
            Some(left) => {
                *allowance = left;
                ControlFlow::Continue(())
            }
            None => ControlFlow::Break(None),
        }
    }
}

#[cfg(test)]
#[path = "str_match_legacy_test.rs"]
mod legacy;

#[cfg(test)]
mod tests {
    use arrow::array::StringArray;
    use datafusion::{
        arrow::{
            array::Int64Array,
            datatypes::{Field, Schema},
            record_batch::RecordBatch,
        },
        datasource::MemTable,
        prelude::SessionContext,
    };

    use super::*;

    #[test]
    fn test_str_match_udf_name() {
        let udf = StrMatchUdf::new();
        assert_eq!(udf.name(), super::super::STR_MATCH_UDF_NAME);
    }

    #[test]
    fn test_str_match_udf_return_type_is_boolean() {
        let udf = StrMatchUdf::new();
        let rt = udf.return_type(&[]).unwrap();
        assert_eq!(rt, DataType::Boolean);
    }

    #[test]
    fn test_str_match_ignore_case_udf_name() {
        let udf = StrMatchIgnoreCaseUdf::new();
        assert_eq!(udf.name(), super::super::STR_MATCH_UDF_IGNORE_CASE_NAME);
    }

    #[test]
    fn test_str_match_ignore_case_return_type_is_boolean() {
        let udf = StrMatchIgnoreCaseUdf::new();
        let rt = udf.return_type(&[]).unwrap();
        assert_eq!(rt, DataType::Boolean);
    }

    #[test]
    fn test_str_match_udf_aliases_include_match_field() {
        let udf = StrMatchUdf::new();
        let aliases = udf.aliases();
        assert!(
            aliases
                .iter()
                .any(|a| a == super::super::MATCH_FIELD_UDF_NAME)
        );
    }

    #[tokio::test]
    async fn test_str_match_udf() {
        let sql = vec![
            "select * from t where str_match(log, 'es') and str_match_ignore_case(city, 'be')",
            "select * from t where str_match(log, 'es') and str_match_ignore_case(city, 'BE')",
            "select * from t where str_match(log, 'es') and str_match_ignore_case(city, '')",
            "select * from t where match_field(log, 'es') and match_field_ignore_case(city, 'be')",
            "select * from t where match_field(log, 'es') and match_field_ignore_case(city, 'BE')",
            "select * from t where match_field(log, 'es') and match_field_ignore_case(city, '')",
        ];

        // define a schema.
        let schema = Arc::new(Schema::new(vec![
            Field::new("log", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
            Field::new("city", DataType::Utf8, false),
        ]));

        // define data.
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["this", "is", "a", "test"])),
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                Arc::new(StringArray::from(vec![
                    "New York",
                    "Pune",
                    "San Francisco",
                    "Beijing",
                ])),
            ],
        )
        .unwrap();

        // declare a new context. In spark API, this corresponds to a new spark
        // SQLsession
        let ctx = SessionContext::new();
        ctx.register_udf(STR_MATCH_UDF.clone());
        ctx.register_udf(STR_MATCH_IGNORE_CASE_UDF.clone());

        // declare a table in memory. In spark API, this corresponds to
        // createDataFrame(...).
        let provider = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        ctx.register_table("t", Arc::new(provider)).unwrap();

        for sql in sql {
            let df = ctx.sql(sql).await.unwrap();
            let result = df.collect().await.unwrap();
            let count = result.iter().map(|batch| batch.num_rows()).sum::<usize>();
            assert!(count > 0);
        }
    }

    #[test]
    fn test_str_match_impl_wrong_arg_count_errors() {
        let result = str_match_impl(&[], false);
        assert!(result.is_err());
    }

    #[test]
    fn test_str_match_impl_direct_match() {
        use datafusion::common::ScalarValue;
        let haystack = Arc::new(StringArray::from(vec!["hello world", "foo bar"]));
        let args = [
            ColumnarValue::Array(haystack),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("world".to_string()))),
        ];
        let result = str_match_impl(&args, false).unwrap();
        if let ColumnarValue::Array(out) = result {
            use arrow::array::{Array, BooleanArray};
            let out = out.as_any().downcast_ref::<BooleanArray>().unwrap();
            assert!(out.value(0));
            assert!(!out.value(1));
        } else {
            panic!("expected array result");
        }
    }

    #[test]
    fn test_str_match_impl_case_insensitive() {
        use datafusion::common::ScalarValue;
        let haystack = Arc::new(StringArray::from(vec!["Hello World"]));
        let args = [
            ColumnarValue::Array(haystack),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("world".to_string()))),
        ];
        let result = str_match_impl(&args, true).unwrap();
        if let ColumnarValue::Array(out) = result {
            use arrow::array::{Array, BooleanArray};
            let out = out.as_any().downcast_ref::<BooleanArray>().unwrap();
            assert!(out.value(0));
        } else {
            panic!("expected array result");
        }
    }
    fn invoke_real(args: Vec<ColumnarValue>, ci: bool) -> Result<ColumnarValue> {
        use datafusion::common::config::ConfigOptions;
        let udf = if ci {
            &*STR_MATCH_IGNORE_CASE_UDF
        } else {
            &*STR_MATCH_UDF
        };
        let arg_fields = args
            .iter()
            .enumerate()
            .map(|(i, a)| Arc::new(Field::new(format!("arg{i}"), a.data_type(), true)))
            .collect();
        udf.invoke_with_args(ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows: 8,
            return_field: Arc::new(Field::new("result", DataType::Boolean, true)),
            config_options: Arc::new(ConfigOptions::default()),
        })
    }

    #[test]
    fn test_str_match_native_string_types_and_slices() {
        use arrow::array::StringViewArray;
        let values = vec![
            Some("outside-before"),
            None,
            Some(""),
            Some("Hello WORLD"),
            Some("äÄÉéßİΣσ中文"),
            Some("123456789012"),
            Some("1234567890123"),
            Some("long repeated needle utf8 世界"),
            Some("outside-after"),
        ];
        let view: ArrayRef = Arc::new(StringViewArray::from(values.clone()));
        for haystack_type in [DataType::Utf8View, DataType::Utf8, DataType::LargeUtf8] {
            let full = arrow::compute::cast(&view, &haystack_type).unwrap();
            for sliced in [false, true] {
                let (haystack, inputs) = if sliced {
                    (full.slice(1, 7), &values[1..8])
                } else {
                    (full.clone(), &values[..])
                };
                for pattern in [
                    "",
                    "Hello",
                    "WORLD",
                    "Ä",
                    "ä",
                    "é",
                    "i\u{307}",
                    "世界",
                    "123456789012",
                    "1234567890123",
                    "missing",
                ] {
                    for ci in [false, true] {
                        let mut needle = pattern.to_owned();
                        if ci {
                            needle.make_ascii_lowercase();
                        }
                        let expected = BooleanArray::from(
                            inputs
                                .iter()
                                .map(|v| {
                                    v.map(|v| {
                                        if ci {
                                            v.to_lowercase().contains(&needle)
                                        } else {
                                            v.contains(&needle)
                                        }
                                    })
                                })
                                .collect::<Vec<_>>(),
                        );
                        for scalar in [
                            ScalarValue::Utf8(Some(pattern.into())),
                            ScalarValue::Utf8View(Some(pattern.into())),
                            ScalarValue::LargeUtf8(Some(pattern.into())),
                        ] {
                            let result = invoke_real(
                                vec![
                                    ColumnarValue::Array(haystack.clone()),
                                    ColumnarValue::Scalar(scalar),
                                ],
                                ci,
                            )
                            .unwrap();
                            let ColumnarValue::Array(result) = result else {
                                panic!("expected BooleanArray");
                            };
                            assert_eq!(
                                result.as_any().downcast_ref::<BooleanArray>().unwrap(),
                                &expected,
                                "{haystack_type:?} sliced={sliced} pattern={pattern:?} ci={ci}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn test_str_match_keeps_null_and_scalar_argument_errors() {
        use arrow::array::StringViewArray;
        let array: ArrayRef = Arc::new(StringViewArray::from(vec![None, Some("x")]));
        for ci in [false, true] {
            for scalar in [
                ScalarValue::Utf8(None),
                ScalarValue::Utf8View(None),
                ScalarValue::LargeUtf8(None),
            ] {
                assert!(
                    invoke_real(
                        vec![
                            ColumnarValue::Array(array.clone()),
                            ColumnarValue::Scalar(scalar)
                        ],
                        ci
                    )
                    .unwrap_err()
                    .to_string()
                    .contains("types[needle]")
                );
            }
            assert!(
                invoke_real(
                    vec![
                        ColumnarValue::Scalar(ScalarValue::Int64(Some(1))),
                        ColumnarValue::Scalar(ScalarValue::Utf8(Some("x".into())))
                    ],
                    ci
                )
                .unwrap_err()
                .to_string()
                .contains("types[haystack]")
            );
            assert!(
                invoke_real(
                    vec![
                        ColumnarValue::Array(array.clone()),
                        ColumnarValue::Array(array.clone())
                    ],
                    ci
                )
                .unwrap_err()
                .to_string()
                .contains("types[needle]")
            );
        }
    }

    #[test]
    fn test_str_match_constant_haystack_is_matched_as_one_row() {
        let needle = || ColumnarValue::Scalar(ScalarValue::Utf8(Some("Bc".into())));
        for (haystack, sensitive, insensitive) in [
            (Some("aBcd"), Some(true), Some(true)),
            (Some("abcd"), Some(false), Some(true)),
            (Some(""), Some(false), Some(false)),
            (None, None, None),
        ] {
            let owned = haystack.map(str::to_string);
            for scalar in [
                ScalarValue::Utf8(owned.clone()),
                ScalarValue::LargeUtf8(owned.clone()),
                ScalarValue::Utf8View(owned.clone()),
            ] {
                for (ci, expected) in [(false, sensitive), (true, insensitive)] {
                    let ColumnarValue::Scalar(result) =
                        invoke_real(vec![ColumnarValue::Scalar(scalar.clone()), needle()], ci)
                            .unwrap()
                    else {
                        panic!("a constant haystack must give a constant result");
                    };
                    assert_eq!(result, ScalarValue::Boolean(expected), "{scalar:?} ci={ci}");
                }
            }
        }
    }

    /// Regression: wrapping a sparse column in COALESCE/CASE evaluates to a scalar
    /// constant for an all-null batch, which must not fail the query.
    #[tokio::test]
    async fn test_str_match_over_coalesce_and_case_of_an_all_null_batch() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let all_null = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![None::<&str>, None])),
            ],
        )
        .unwrap();
        let mixed = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![3, 4, 5])),
                Arc::new(StringArray::from(vec![
                    Some("SVC-Run"),
                    None,
                    Some("other"),
                ])),
            ],
        )
        .unwrap();
        let ctx = SessionContext::new();
        ctx.register_udf(STR_MATCH_UDF.clone());
        ctx.register_udf(STR_MATCH_IGNORE_CASE_UDF.clone());
        let provider = MemTable::try_new(schema, vec![vec![all_null], vec![mixed]]).unwrap();
        ctx.register_table("t", Arc::new(provider)).unwrap();
        for (predicate, expected) in [
            ("str_match(coalesce(name, ''), 'SVC-')", vec![3]),
            (
                "NOT str_match(coalesce(name, ''), 'SVC-')",
                vec![1, 2, 4, 5],
            ),
            (
                "str_match(coalesce(name, 'SVC-default'), 'SVC-')",
                vec![1, 2, 3, 4],
            ),
            (
                "str_match(CASE WHEN name IS NOT NULL THEN name ELSE '' END, 'SVC-')",
                vec![3],
            ),
            (
                "str_match(CASE WHEN name = 'other' THEN name END, 'the')",
                vec![5],
            ),
            ("str_match_ignore_case(coalesce(name, ''), 'svc-')", vec![3]),
            (
                "id < 3 OR NOT str_match(coalesce(name, ''), 'SVC-')",
                vec![1, 2, 4, 5],
            ),
        ] {
            let sql = format!("SELECT id FROM t WHERE {predicate} ORDER BY id");
            let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
            let ids: Vec<i64> = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values()
                        .to_vec()
                })
                .collect();
            assert_eq!(ids, expected, "{sql}");
        }
    }

    #[tokio::test]
    async fn test_str_match_sql_plans_native_view_without_cast() {
        use arrow::array::StringViewArray;
        use datafusion::physical_plan::displayable;
        let ctx = SessionContext::new();
        ctx.register_udf(STR_MATCH_UDF.clone());
        ctx.register_udf(STR_MATCH_IGNORE_CASE_UDF.clone());
        let schema = Arc::new(Schema::new(vec![
            Field::new("body", DataType::Utf8View, true),
            Field::new("id", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringViewArray::from(vec![
                    None,
                    Some(""),
                    Some("Hello WORLD 世界"),
                    Some("hello world"),
                    Some("Ä ä İ"),
                ])),
                Arc::new(Int64Array::from(vec![0, 1, 2, 3, 4])),
            ],
        )
        .unwrap();
        ctx.register_table(
            "native_view",
            Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap()),
        )
        .unwrap();
        for function in [
            "str_match",
            "str_match_ignore_case",
            "match_field",
            "match_field_ignore_case",
        ] {
            for needle in ["", "Hello", "WORLD", "Ä", "世界"] {
                let sql = format!(
                    "SELECT id FROM native_view WHERE {function}(body, '{needle}') ORDER BY id"
                );
                let df = ctx.sql(&sql).await.unwrap();
                let plan = df.create_physical_plan().await.unwrap();
                let display = displayable(plan.as_ref()).indent(true).to_string();
                assert!(
                    !display.to_uppercase().contains("CAST("),
                    "native view haystack must not be copied: {display}"
                );
                let native = datafusion::physical_plan::collect(plan, ctx.task_ctx())
                    .await
                    .unwrap();
                let old = ctx.sql(&format!("SELECT id FROM native_view WHERE {function}(CAST(body AS VARCHAR), '{needle}') ORDER BY id")).await.unwrap().collect().await.unwrap();
                let ids = |batches: &[RecordBatch]| {
                    batches
                        .iter()
                        .flat_map(|b| {
                            b.column(0)
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .unwrap()
                                .values()
                                .to_vec()
                        })
                        .collect::<Vec<_>>()
                };
                assert_eq!(ids(&native), ids(&old), "{sql}");
            }
        }
    }

    #[test]
    fn test_str_match_native_index_expr_and_wire_roundtrip() {
        use arrow::array::StringViewArray;
        use datafusion::physical_plan::{ExecutionPlan, empty::EmptyExec, filter::FilterExec};
        use datafusion_proto::bytes::{
            physical_plan_from_bytes_with_extension_codec,
            physical_plan_to_bytes_with_extension_codec,
        };

        use crate::index::Condition;
        let codec = crate::datafusion::distributed_plan::codec::get_physical_extension_codec();
        let ctx = SessionContext::new();
        ctx.register_udf(STR_MATCH_UDF.clone());
        ctx.register_udf(STR_MATCH_IGNORE_CASE_UDF.clone());
        let view: ArrayRef = Arc::new(StringViewArray::from(vec![
            None,
            Some(""),
            Some("HELLO world"),
            Some("hello world"),
            Some("long string with 世界"),
        ]));
        for data_type in [DataType::Utf8View, DataType::Utf8, DataType::LargeUtf8] {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "body",
                data_type.clone(),
                true,
            )]));
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![arrow::compute::cast(&view, &data_type).unwrap()],
            )
            .unwrap();
            for ci in [false, true] {
                let expression = Condition::StrMatch("body".into(), "HELLO".into(), !ci)
                    .to_physical_expr(&schema, &[])
                    .unwrap();
                assert!(!expression.to_string().to_uppercase().contains("CAST("));
                let expected = expression
                    .evaluate(&batch)
                    .unwrap()
                    .into_array(batch.num_rows())
                    .unwrap();
                let plan: Arc<dyn ExecutionPlan> = Arc::new(
                    FilterExec::try_new(expression, Arc::new(EmptyExec::new(schema.clone())))
                        .unwrap(),
                );
                let bytes = physical_plan_to_bytes_with_extension_codec(plan, &codec).unwrap();
                let decoded =
                    physical_plan_from_bytes_with_extension_codec(&bytes, &ctx.task_ctx(), &codec)
                        .unwrap();
                let decoded = decoded.downcast_ref::<FilterExec>().unwrap();
                let actual = decoded
                    .predicate()
                    .evaluate(&batch)
                    .unwrap()
                    .into_array(batch.num_rows())
                    .unwrap();
                assert_eq!(actual.to_data(), expected.to_data());
            }
        }
        let schema = Schema::new(vec![Field::new("body", DataType::Int64, false)]);
        assert!(
            Condition::StrMatch("body".into(), "1".into(), true)
                .to_physical_expr(&schema, &[])
                .is_err()
        );
        assert!(
            Condition::StrMatch("missing".into(), "1".into(), true)
                .to_physical_expr(&schema, &[])
                .is_err()
        );
    }
    #[tokio::test]
    async fn test_str_match_wire_plans_cross_execute_with_utf8_only_nodes() {
        use arrow::array::StringViewArray;
        use datafusion::physical_plan::{ExecutionPlan, filter::FilterExec};
        use datafusion_proto::bytes::{
            physical_plan_from_bytes_with_extension_codec,
            physical_plan_to_bytes_with_extension_codec,
        };

        use crate::datafusion::table_provider::empty_table::NewEmptyTable;

        fn predicate(
            plan: &Arc<dyn ExecutionPlan>,
        ) -> Arc<dyn datafusion::physical_expr::PhysicalExpr> {
            if let Some(filter) = plan.downcast_ref::<FilterExec>() {
                return filter.predicate().clone();
            }
            assert_eq!(plan.children().len(), 1, "expected unary SQL filter plan");
            predicate(plan.children()[0])
        }

        let codec = crate::datafusion::distributed_plan::codec::get_physical_extension_codec();
        let view: ArrayRef = Arc::new(StringViewArray::from(vec![
            None,
            Some(""),
            Some("Hello WORLD 世界"),
            Some("hello world"),
            Some("Ä ä İ"),
            Some("1234567890123"),
        ]));
        for ty in [DataType::Utf8View, DataType::Utf8, DataType::LargeUtf8] {
            let schema = Arc::new(Schema::new(vec![Field::new("body", ty.clone(), true)]));
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![arrow::compute::cast(&view, &ty).unwrap()],
            )
            .unwrap();
            // Utf8-only implementation, the deployed one (Utf8 signature
            // over the native implementation), and the current one.
            let exact =
                || Signature::exact(vec![DataType::Utf8, DataType::Utf8], Volatility::Stable);
            let contexts = [
                SessionContext::new(),
                SessionContext::new(),
                SessionContext::new(),
            ];
            contexts[0].register_udf(legacy::STR_MATCH_UDF.clone());
            contexts[0].register_udf(legacy::STR_MATCH_IGNORE_CASE_UDF.clone());
            contexts[1].register_udf(ScalarUDF::from(StrMatchUdf { signature: exact() }));
            contexts[1].register_udf(ScalarUDF::from(StrMatchIgnoreCaseUdf {
                signature: exact(),
            }));
            contexts[2].register_udf(STR_MATCH_UDF.clone());
            contexts[2].register_udf(STR_MATCH_IGNORE_CASE_UDF.clone());
            for ctx in &contexts {
                ctx.register_table("wire", Arc::new(NewEmptyTable::new("wire", schema.clone())))
                    .unwrap();
            }
            for name in [
                "str_match",
                "str_match_ignore_case",
                "match_field",
                "match_field_ignore_case",
            ] {
                for needle in ["", "Hello", "WORLD", "Ä", "世界", "missing"] {
                    let mut encoded = Vec::new();
                    let mut expected = None;
                    for ctx in &contexts {
                        let plan = ctx
                            .sql(&format!(
                                "SELECT * FROM wire WHERE {name}(body, '{needle}')"
                            ))
                            .await
                            .unwrap()
                            .create_physical_plan()
                            .await
                            .unwrap();
                        let expression = predicate(&plan);
                        let utf8_signature = encoded.len() < 2;
                        assert_eq!(
                            expression.to_string().to_uppercase().contains("CAST("),
                            utf8_signature && ty != DataType::Utf8,
                            "{ty:?} {name} {needle:?} utf8_signature={utf8_signature}: {expression}"
                        );
                        let result = expression
                            .evaluate(&batch)
                            .unwrap()
                            .into_array(batch.num_rows())
                            .unwrap();
                        if let Some(ref previous) = expected {
                            assert_eq!(&result.to_data(), previous);
                        } else {
                            expected = Some(result.to_data());
                        }
                        encoded.push(
                            physical_plan_to_bytes_with_extension_codec(plan, &codec).unwrap(),
                        );
                    }
                    assert_eq!(encoded[0], encoded[1], "{ty:?} {name} {needle:?}");
                    assert_eq!(
                        encoded[1] == encoded[2],
                        ty == DataType::Utf8,
                        "{ty:?} {name} {needle:?}"
                    );
                    // Plans with the cast run everywhere. A cast-free plan
                    // runs on every node with the native implementation,
                    // which includes the deployed one.
                    for (index, bytes) in encoded.iter().enumerate() {
                        let first = if index == 2 && ty != DataType::Utf8 {
                            1
                        } else {
                            0
                        };
                        for ctx in &contexts[first..] {
                            let decoded = physical_plan_from_bytes_with_extension_codec(
                                bytes,
                                &ctx.task_ctx(),
                                &codec,
                            )
                            .unwrap();
                            let result = predicate(&decoded)
                                .evaluate(&batch)
                                .unwrap()
                                .into_array(batch.num_rows())
                                .unwrap();
                            assert_eq!(Some(result.to_data()), expected);
                        }
                    }
                }
            }
        }
    }

    /// `match_strings` as it was before the in-place search. It defines the
    /// result of both functions.
    fn reference_match_strings<'a>(
        haystacks: impl Iterator<Item = Option<&'a str>>,
        finder: &memchr::memmem::Finder<'_>,
        case_insensitive: bool,
    ) -> BooleanArray {
        haystacks
            .map(|haystack| {
                haystack.map(|haystack| {
                    if case_insensitive {
                        finder.find(haystack.to_lowercase().as_bytes()).is_some()
                    } else {
                        finder.find(haystack.as_bytes()).is_some()
                    }
                })
            })
            .collect()
    }

    /// The reference result for a needle as the query wrote it.
    fn reference(values: &[Option<&str>], needle: &str, case_insensitive: bool) -> BooleanArray {
        let mut needle = needle.to_string();
        if case_insensitive {
            needle.make_ascii_lowercase();
        }
        let finder = memchr::memmem::Finder::new(needle.as_bytes());
        reference_match_strings(values.iter().copied(), &finder, case_insensitive)
    }

    /// What `str_match_ignore_case` evaluates for a needle as the query wrote it.
    fn ignore_case(values: &[Option<&str>], needle: &str) -> BooleanArray {
        let mut needle = needle.to_string();
        needle.make_ascii_lowercase();
        let finder = memchr::memmem::Finder::new(needle.as_bytes());
        let folded = FoldedNeedle::new(needle.as_bytes());
        match_strings(values.iter().copied(), &finder, Some(&folded))
    }

    fn mixed_case(text: &str) -> String {
        text.chars()
            .enumerate()
            .map(|(index, c)| {
                if index % 2 == 0 {
                    c.to_ascii_uppercase()
                } else {
                    c.to_ascii_lowercase()
                }
            })
            .collect()
    }

    #[test]
    fn test_str_match_ignore_case_documented_results() {
        let long_line = format!(
            "{} TimeOut after 30s {}",
            "x=1 ".repeat(300),
            "y ".repeat(200)
        );
        for (haystack, needle, expected) in [
            (Some("Hello WORLD"), "o w", Some(true)),
            (Some("Hello WORLD"), "O W", Some(true)),
            (Some("Hello WORLD"), "ow", Some(false)),
            (
                Some("status=500 Internal Server Error"),
                "ERROR",
                Some(true),
            ),
            (
                Some("status=500 Internal Server Error"),
                "status=50",
                Some(true),
            ),
            (
                Some("status=500 Internal Server Error"),
                "status=501",
                Some(false),
            ),
            (Some(long_line.as_str()), "timeout AFTER", Some(true)),
            (Some(long_line.as_str()), "timeout  after", Some(false)),
            (Some(""), "", Some(true)),
            (Some("abc"), "", Some(true)),
            (None, "", None),
            (None, "abc", None),
            (Some(""), "a", Some(false)),
            (Some("ab"), "abc", Some(false)),
            (Some("AB"), "ab", Some(true)),
            // only letters have two cases: `@` is not `` ` `` and `[` is not `{`
            (Some("@[\\]^"), "`", Some(false)),
            (Some("@[\\]^"), "{", Some(false)),
            (Some("`{|}~"), "@", Some(false)),
            (Some("`{|}~"), "{|}", Some(true)),
            // U+212A KELVIN SIGN lowercases to the ASCII letter
            (Some("\u{212A}elvin 273"), "kelvin", Some(true)),
            (Some("\u{212A}elvin 273"), "KELVIN", Some(true)),
            // U+0130 lowercases to `i` and U+0307: three bytes from two
            (Some("\u{130}stanbul"), "i", Some(true)),
            (Some("\u{130}stanbul"), "i\u{307}stanbul", Some(true)),
            (Some("\u{130}stanbul"), "istanbul", Some(false)),
            // the needle is lowercased in ASCII only, the row in Unicode
            (Some("\u{130}stanbul"), "\u{130}", Some(false)),
            (Some("\u{c4}rger"), "\u{c4}", Some(false)),
            (Some("\u{c4}rger"), "\u{e4}RGER", Some(true)),
            // U+00DF has no other case here, U+1E9E lowercases to it: two bytes from three
            (Some("Stra\u{df}e"), "STRASSE", Some(false)),
            (Some("Stra\u{df}e"), "A\u{df}E", Some(true)),
            (Some("STRA\u{1e9e}E"), "\u{df}", Some(true)),
            (Some("STRASSE"), "\u{df}", Some(false)),
            // final sigma
            (Some("\u{39f}\u{394}\u{39f}\u{3a3}"), "\u{3c2}", Some(true)),
            (Some("\u{39f}\u{394}\u{39f}\u{3a3}"), "\u{3c3}", Some(false)),
            (
                Some("\u{65e5}\u{672c}\u{8a9e} ERROR \u{767a}\u{751f}"),
                "error \u{767a}",
                Some(true),
            ),
            (
                Some("\u{65e5}\u{672c}\u{8a9e} ERROR \u{767a}\u{751f}"),
                "error\u{767a}",
                Some(false),
            ),
            (Some("\u{1f525} Fatal \u{1f525}"), "FATAL", Some(true)),
        ] {
            assert_eq!(
                ignore_case(&[haystack], needle),
                BooleanArray::from(vec![expected]),
                "{haystack:?} {needle:?}"
            );
            assert_eq!(
                reference(&[haystack], needle, true),
                BooleanArray::from(vec![expected]),
                "reference: {haystack:?} {needle:?}"
            );
        }
    }

    #[test]
    fn test_str_match_equals_the_lowercase_copy_for_every_input_kind() {
        use arrow::array::StringViewArray;
        let log_line = format!(
            "2026-01-01T00:00:00Z INFO svc - {} Connection Refused by 198.51.100.1 {}",
            "request completed ".repeat(60),
            "retry scheduled ".repeat(60)
        );
        let log_line_then_kelvin = format!("{log_line} 273 \u{212A}");
        let umlaut_then_log_line = format!("\u{c4} {log_line}");
        let near_misses = "000000000000000f".repeat(40);
        let near_misses_then_match = format!("{near_misses}0000000000000000");
        let values = vec![
            Some("outside-before"),
            None,
            Some(""),
            Some("a"),
            Some("A"),
            Some("An Error occurred"),
            Some("eRRoR at the start and at the end: ErroR"),
            Some("STATUS=500"),
            Some("connection  refused"),
            Some("\u{130}stanbul"),
            Some("i\u{307}stanbul"),
            Some("ISTANBUL"),
            Some("Stra\u{df}e"),
            Some("STRASSE"),
            Some("STRA\u{1e9e}E"),
            Some("\u{212A}elvin 273"),
            Some("\u{212B}ngstr\u{f6}m"),
            Some("\u{39f}\u{394}\u{39f}\u{3a3}"),
            Some("\u{1f48}\u{394}\u{3a5}\u{3a3}\u{3a3}\u{395}\u{38e}\u{3a3}"),
            Some("\u{65e5}\u{672c}\u{8a9e}\u{306e}\u{30ed}\u{30b0} ERROR \u{767a}\u{751f}"),
            Some("\u{9519}\u{8bef}: Timeout \u{8d85}\u{65f6}"),
            Some("\u{1c5}\u{fb01}"),
            Some("\u{1f525} ERROR \u{1f525}"),
            Some("@[\\]^_`{|}~"),
            Some("a\0b\0C"),
            None,
            Some(log_line.as_str()),
            Some(log_line_then_kelvin.as_str()),
            Some(umlaut_then_log_line.as_str()),
            Some(near_misses.as_str()),
            Some(near_misses_then_match.as_str()),
            Some("outside-after"),
        ];
        let longer_than_any_row = "abc ".repeat(1000);
        let beyond_the_pair_offsets = format!("{}Refused", "request completed ".repeat(20));
        let needles = [
            "",
            "a",
            "A",
            "e",
            "Error",
            "ERROR",
            "refused",
            "Connection Refused BY",
            "status=500",
            "=5",
            "  ",
            "i",
            "istanbul",
            "\u{130}",
            "i\u{307}",
            "\u{df}",
            "\u{1e9e}",
            "ss",
            "stra\u{df}e",
            "k",
            "K",
            "kelvin",
            "273 k",
            "\u{e5}",
            "\u{3c3}",
            "\u{3c2}",
            "\u{3a3}",
            "\u{3bf}\u{3c2}",
            "\u{8a9e}",
            "error \u{767a}\u{751f}",
            "timeout \u{8d85}",
            "\u{1c6}",
            "`",
            "{",
            "@",
            "[",
            "\0c",
            "0000000000000000",
            "000000000000000F0",
            "outside",
            longer_than_any_row.as_str(),
            beyond_the_pair_offsets.as_str(),
        ];
        let view: ArrayRef = Arc::new(StringViewArray::from(values.clone()));
        for haystack_type in [DataType::Utf8View, DataType::Utf8, DataType::LargeUtf8] {
            let full = arrow::compute::cast(&view, &haystack_type).unwrap();
            for (haystack, inputs) in [
                (full.clone(), &values[..]),
                (
                    full.slice(1, values.len() - 2),
                    &values[1..values.len() - 1],
                ),
            ] {
                for needle in needles {
                    for ci in [false, true] {
                        let expected = reference(inputs, needle, ci);
                        for scalar in [
                            ScalarValue::Utf8(Some(needle.into())),
                            ScalarValue::Utf8View(Some(needle.into())),
                            ScalarValue::LargeUtf8(Some(needle.into())),
                        ] {
                            let ColumnarValue::Array(result) = invoke_real(
                                vec![
                                    ColumnarValue::Array(haystack.clone()),
                                    ColumnarValue::Scalar(scalar),
                                ],
                                ci,
                            )
                            .unwrap() else {
                                panic!("expected BooleanArray");
                            };
                            assert_eq!(
                                result.as_any().downcast_ref::<BooleanArray>().unwrap(),
                                &expected,
                                "{haystack_type:?} rows={} needle={needle:?} ci={ci}",
                                inputs.len()
                            );
                        }
                    }
                }
            }
        }
        // a constant haystack is one row
        for needle in needles {
            for ci in [false, true] {
                let expected = reference(&values, needle, ci);
                for (row, value) in values.iter().enumerate() {
                    let owned = value.map(str::to_string);
                    for scalar in [
                        ScalarValue::Utf8(owned.clone()),
                        ScalarValue::LargeUtf8(owned.clone()),
                        ScalarValue::Utf8View(owned.clone()),
                    ] {
                        let ColumnarValue::Scalar(result) = invoke_real(
                            vec![
                                ColumnarValue::Scalar(scalar),
                                ColumnarValue::Scalar(ScalarValue::Utf8(Some(needle.into()))),
                            ],
                            ci,
                        )
                        .unwrap() else {
                            panic!("a constant haystack must give a constant result");
                        };
                        assert_eq!(
                            result,
                            ScalarValue::try_from_array(&expected, row).unwrap(),
                            "{value:?} needle={needle:?} ci={ci}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn test_str_match_ignore_case_finds_the_needle_at_every_position_without_a_copy() {
        // No byte of a needle, in either case, is in the filler.
        let filler = |len: usize| -> String {
            (0..len)
                .map(|index| char::from(b"-abc "[index % 5]))
                .collect()
        };
        let longer_than_a_step = "Qx7=zq8+ZW9_xk6;Jv5,Ym4.Hp3:Gn2/R";
        let two_steps = format!("{longer_than_a_step}dEfGhIjKlMnOpQrStUvWxYz0123456789=+_;");
        // 300 bytes: the two bytes compared first come from the first 255
        let beyond_the_pair_offsets = (100..175).map(|n| format!("{n}=")).collect::<String>();
        let repeating = "qzx".repeat(11);
        // The needle is found in place wherever it is. So is its absence,
        // unless the row compares too many bytes in vain for its length: all
        // but the last byte of a long needle, or of a repeating one at every
        // repetition. Such a row may be left to the copy.
        for (needle, near_miss_in_place) in [
            ("q", true),
            ("qz", true),
            ("Qx7=z", true),
            (longer_than_a_step, true),
            (two_steps.as_str(), true),
            (beyond_the_pair_offsets.as_str(), false),
            (repeating.as_str(), false),
        ] {
            let mut lowered = needle.to_string();
            lowered.make_ascii_lowercase();
            let folded = FoldedNeedle::new(lowered.as_bytes());
            let written = mixed_case(needle);
            let mut rows = Vec::new();
            for len in needle.len()..=needle.len() + 2 * LANES + 3 {
                for at in 0..=len - needle.len() {
                    let before = filler(at);
                    let after = filler(len - needle.len() - at);
                    let with_needle = format!("{before}{written}{after}");
                    let near_miss = format!("{before}{}-{after}", &written[..written.len() - 1]);
                    assert_eq!(
                        folded.find_in_place(with_needle.as_bytes()),
                        Some(true),
                        "{with_needle:?} {needle:?}"
                    );
                    if near_miss_in_place {
                        assert_eq!(
                            folded.find_in_place(near_miss.as_bytes()),
                            Some(false),
                            "{near_miss:?} {needle:?}"
                        );
                    }
                    // one character that is not ASCII, before and after the needle
                    rows.push(format!("\u{e9}{with_needle}"));
                    rows.push(format!("{with_needle}\u{e9}"));
                    rows.push(format!("\u{e9}{near_miss}"));
                    rows.push(format!("{near_miss}\u{212A}"));
                    rows.push(with_needle);
                    rows.push(near_miss);
                }
            }
            for len in 0..needle.len() {
                assert_eq!(
                    folded.find_in_place(&written.as_bytes()[..len]),
                    Some(false),
                    "{len} bytes of {needle:?}"
                );
            }
            let values = rows
                .iter()
                .map(|row| Some(row.as_str()))
                .collect::<Vec<_>>();
            let found = ignore_case(&values, needle);
            assert_eq!(found, reference(&values, needle, true), "{needle:?}");
            // rows come in sixes: the needle is in the first, second and fifth
            for (row, found) in found.iter().enumerate() {
                assert_eq!(found, Some(matches!(row % 6, 0 | 1 | 4)), "{:?}", rows[row]);
            }
        }
    }

    #[test]
    fn test_str_match_ignore_case_leaves_a_row_of_near_misses_to_the_copy() {
        let needle = "0000000000000000";
        let folded = FoldedNeedle::new(needle.as_bytes());
        let near_misses = "000000000000000f".repeat(125);
        assert_eq!(folded.find_in_place(near_misses.as_bytes()), None);
        let then_match = format!("{near_misses}{needle}");
        assert_eq!(folded.find_in_place(then_match.as_bytes()), None);
        let match_first = format!("{needle}{near_misses}");
        assert_eq!(folded.find_in_place(match_first.as_bytes()), Some(true));
        // one run of near misses is within the allowance of a long row
        let few = format!("000000000000000f{}", "-".repeat(1000));
        assert_eq!(folded.find_in_place(few.as_bytes()), Some(false));
        let values = [
            Some(near_misses.as_str()),
            Some(then_match.as_str()),
            Some(match_first.as_str()),
            Some(few.as_str()),
        ];
        assert_eq!(
            ignore_case(&values, needle),
            BooleanArray::from(vec![false, true, true, false])
        );
        assert_eq!(
            ignore_case(&values, needle),
            reference(&values, needle, true)
        );
    }

    #[test]
    fn test_str_match_ignore_case_random_rows_equal_the_lowercase_copy() {
        struct Rng(u64);
        impl Rng {
            fn below(&mut self, bound: u64) -> u64 {
                self.0 ^= self.0 << 13;
                self.0 ^= self.0 >> 7;
                self.0 ^= self.0 << 17;
                self.0 % bound
            }

            /// Few distinct characters, so that short needles occur. One in
            /// 40 is not ASCII, among them the ones whose lowercase form has
            /// another length.
            fn text(&mut self, len: u64, ascii: &[u8]) -> String {
                const OTHER: [char; 10] = [
                    '\u{e9}',
                    '\u{c9}',
                    '\u{130}',
                    '\u{df}',
                    '\u{1e9e}',
                    '\u{212A}',
                    '\u{3a3}',
                    '\u{3c3}',
                    '\u{4e2d}',
                    '\u{1f525}',
                ];
                (0..len)
                    .map(|_| {
                        if self.below(40) == 0 {
                            OTHER[self.below(OTHER.len() as u64) as usize]
                        } else {
                            char::from(ascii[self.below(ascii.len() as u64) as usize])
                        }
                    })
                    .collect()
            }
        }
        // No row has the letters k and i. A needle with one of them matches
        // only where the lowercase form of a character that is not ASCII
        // has it: U+212A becomes `k`, U+0130 becomes `i` and U+0307.
        const ROW_ASCII: &[u8] = b"aAbBeE zZ01=-";
        const NEEDLE_ASCII: &[u8] = b"aAbBeE zZ01=-kKiI";
        let mut rng = Rng(0x2545_F491_4F6C_DD1D);
        let mut matched = 0;
        let mut matched_in_the_lowercase_form_alone = 0;
        let mut rows_with_other_characters = 0;
        for _ in 0..600 {
            let needle_len = rng.below(7);
            let needle = rng.text(needle_len, NEEDLE_ASCII);
            let rows = (0..48)
                .map(|_| {
                    if rng.below(16) == 0 {
                        return None;
                    }
                    let len = match rng.below(4) {
                        0 => rng.below(8),
                        1 => rng.below(40),
                        _ => rng.below(200),
                    };
                    Some(rng.text(len, ROW_ASCII))
                })
                .collect::<Vec<_>>();
            let values = rows.iter().map(Option::as_deref).collect::<Vec<_>>();
            let found = ignore_case(&values, &needle);
            assert_eq!(
                found,
                reference(&values, &needle, true),
                "needle={needle:?}"
            );
            matched += found.true_count();
            let lowered = needle.to_ascii_lowercase();
            matched_in_the_lowercase_form_alone += values
                .iter()
                .zip(&found)
                .filter(|(value, found)| {
                    *found == Some(true)
                        && !value.is_some_and(|value| {
                            value.to_ascii_lowercase().contains(lowered.as_str())
                        })
                })
                .count();
            rows_with_other_characters += values
                .iter()
                .flatten()
                .filter(|value| !value.is_ascii())
                .count();
        }
        // the generator reaches both results and both kinds of row
        assert!(matched > 3_000, "{matched}");
        assert!(
            matched_in_the_lowercase_form_alone > 100,
            "{matched_in_the_lowercase_form_alone}"
        );
        assert!(
            rows_with_other_characters > 3_000,
            "{rows_with_other_characters}"
        );
    }
}
