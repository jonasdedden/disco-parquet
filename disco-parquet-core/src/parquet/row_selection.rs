use crate::errors::DiscoParquetError;
use arrow::array::BooleanBufferBuilder;
use parquet::arrow::arrow_reader::{RowSelection, RowSelector};

/// Builder functions for creating RowSelection instances with common patterns
pub struct RowSelectionBuilder;

impl RowSelectionBuilder {
    /// Create a RowSelection that selects a range of indexes
    ///
    /// # Arguments
    /// * `start` - On which index the range shall start
    /// * `end` - On which index the range shall end (exclusive)
    /// * `step` - Step size between two indices (optional, will be 1 if not set)
    ///
    /// # Examples
    /// ```
    /// use disco_parquet_core::parquet::row_selection::RowSelectionBuilder;
    ///
    /// // Select rows 10 to 20 (exclusive)
    /// let selection = RowSelectionBuilder::range(10, 20, None).unwrap();
    /// assert_eq!(selection.row_count(), 10);
    ///
    /// // Select every other row from 0 to 10
    /// let selection = RowSelectionBuilder::range(0, 10, Some(2)).unwrap();
    /// assert_eq!(selection.row_count(), 5);
    /// ```
    pub fn range(
        start: usize,
        end: usize,
        step: Option<usize>,
    ) -> Result<RowSelection, DiscoParquetError> {
        let step = step.unwrap_or(1);

        if start >= end || step == 0 {
            return Err(DiscoParquetError::InvalidParameters(format!(
                "Invalid range parameters (`start < end` and `size >= 1` have to be satisfied): (start={}, end={}, step={})",
                start, end, step
            )));
        }

        if step == 1 {
            return Ok(RowSelection::from_consecutive_ranges(
                std::iter::once(start..end),
                end,
            ));
        }
        let indices = (start..end).step_by(step);
        // A stepped range needs a selector per hit plus the gaps. Use a shared bitmap
        // when even the hits alone cost more. Include the skipped prefix in its cost.
        if end.div_ceil(8) < indices.len().saturating_mul(size_of::<RowSelector>()) {
            let mut mask = BooleanBufferBuilder::new(end);
            mask.advance(end);
            for i in indices {
                mask.set_bit(i, true);
            }
            return Ok(mask.finish().into());
        }
        Ok(RowSelection::from_consecutive_ranges(
            indices.map(|i| i..i + 1),
            end,
        ))
    }

    /// Create a RowSelection that selects specific row indices
    ///
    /// # Arguments
    /// * `indices` - Sorted vector of row indices to select
    ///
    /// # Errors
    /// DiscoParquetError::InvalidParameters if indices are not sorted or contain duplicates
    ///
    /// # Examples
    /// ```
    /// use disco_parquet_core::parquet::row_selection::RowSelectionBuilder;
    ///
    /// // Select rows at indices 0, 5, 10, 15
    /// let selection = RowSelectionBuilder::from_indices(vec![0, 5, 10, 15].as_slice()).unwrap();
    /// assert_eq!(selection.row_count(), 4);
    /// ```
    pub fn from_indices(indices: &[usize]) -> Result<RowSelection, DiscoParquetError> {
        if !indices.is_sorted_by(|a, b| a < b) {
            return Err(DiscoParquetError::InvalidParameters(
                "Indices must be sorted and unique".to_owned(),
            ));
        }
        let end = match indices.last() {
            None => 0,
            Some(last) => last.checked_add(1).ok_or_else(|| {
                DiscoParquetError::InvalidParameters("Row index too large".to_owned())
            })?,
        };
        Ok(RowSelection::from_consecutive_ranges(
            indices.iter().map(|&i| i..i + 1),
            end,
        ))
    }
}

#[cfg(test)]
mod tests {
    use crate::parquet::row_selection::RowSelectionBuilder;
    use parquet::arrow::arrow_reader::RowSelector;

    #[test]
    fn test_from_indices() {
        let selection = RowSelectionBuilder::from_indices(vec![0, 5, 10, 15].as_slice()).unwrap();
        assert_eq!(selection.row_count(), 4);
        assert!(selection.selects_any());
        assert_eq!(
            selection.iter().copied().collect::<Vec<_>>(),
            vec![
                RowSelector::select(1), // index 0 is selected
                RowSelector::skip(4),   // skips to index 5
                RowSelector::select(1), // index 5 is selected
                RowSelector::skip(4),   // skips to index 10
                RowSelector::select(1), // index 10 is selected
                RowSelector::skip(4),   // skips to index 15
                RowSelector::select(1), // index 15 is selected
            ]
        );
    }

    #[test]
    fn test_from_indices_empty() {
        let selection = RowSelectionBuilder::from_indices(vec![].as_slice()).unwrap();
        assert_eq!(selection.row_count(), 0);
        assert!(!selection.selects_any());
        assert_eq!(selection.iter().copied().collect::<Vec<_>>(), vec![]);
    }

    #[test]
    fn indices_cannot_overflow_the_row_count() {
        assert!(RowSelectionBuilder::from_indices(&[usize::MAX]).is_err());
    }

    #[test]
    fn test_from_indices_unsorted() {
        let err = RowSelectionBuilder::from_indices(vec![5, 0, 10].as_slice())
            .err()
            .unwrap();

        assert_eq!(
            err.to_string(),
            "Invalid parameters: Indices must be sorted and unique"
        )
    }

    #[test]
    fn test_range_continuous() {
        // Select rows 10-20 (exclusive)
        let selection = RowSelectionBuilder::range(10, 20, None).unwrap();
        assert_eq!(selection.row_count(), 10);
        assert_eq!(selection.skipped_row_count(), 10);
        assert!(selection.selects_any());
        assert_eq!(
            selection.iter().copied().collect::<Vec<_>>(),
            vec![
                RowSelector::skip(10),   // skips to index 10
                RowSelector::select(10), // index 10-20 are selected
            ]
        );
    }

    #[test]
    fn test_range_from_zero() {
        // Select rows 0-10 (exclusive)
        let selection = RowSelectionBuilder::range(0, 10, None).unwrap();
        assert_eq!(selection.row_count(), 10);
        assert_eq!(selection.skipped_row_count(), 0);
        assert!(selection.selects_any());
        assert_eq!(
            selection.iter().copied().collect::<Vec<_>>(),
            vec![
                RowSelector::select(10), // index 0-10 are selected
            ]
        );
    }

    #[test]
    fn test_range_with_step() {
        // Select every other row from 0 to 10: 0, 2, 4, 6, 8
        let selection = RowSelectionBuilder::range(0, 10, Some(2)).unwrap();
        assert_eq!(selection.row_count(), 5);
        assert!(selection.selects_any());
        assert_eq!(
            selection.iter().copied().collect::<Vec<_>>(),
            vec![
                RowSelector::select(1), // index 0 is selected
                RowSelector::skip(1),   // skips to index 2
                RowSelector::select(1), // index 2 is selected
                RowSelector::skip(1),   // skips to index 4
                RowSelector::select(1), // index 4 is selected
                RowSelector::skip(1),   // skips to index 6
                RowSelector::select(1), // index 6 is selected
                RowSelector::skip(1),   // skips to index 8
                RowSelector::select(1), // index 8 is selected
                RowSelector::skip(1),   // skips to index 10
            ]
        );
    }

    #[test]
    fn test_range_with_step_from_nonzero() {
        // Select rows 5, 8, 11 (from 5 to 12 with step 3)
        let selection = RowSelectionBuilder::range(5, 12, Some(3)).unwrap();
        assert_eq!(selection.row_count(), 3);
        assert!(selection.selects_any());
        assert_eq!(
            selection.iter().copied().collect::<Vec<_>>(),
            vec![
                RowSelector::skip(5),   // skips to index 5
                RowSelector::select(1), // index 5 is selected
                RowSelector::skip(2),   // skips to index 8
                RowSelector::select(1), // index 8 is selected
                RowSelector::skip(2),   // skips to index 11
                RowSelector::select(1), // index 11 is selected
            ]
        );
    }

    #[test]
    fn test_range_invalid_empty() {
        let err = RowSelectionBuilder::range(10, 10, None).err().unwrap();
        assert_eq!(
            err.to_string(),
            "Invalid parameters: Invalid range parameters (`start < end` and `size >= 1` have to be satisfied): (start=10, end=10, step=1)"
        );
    }

    #[test]
    fn test_range_invalid_reversed() {
        let err = RowSelectionBuilder::range(20, 10, None).err().unwrap();
        assert_eq!(
            err.to_string(),
            "Invalid parameters: Invalid range parameters (`start < end` and `size >= 1` have to be satisfied): (start=20, end=10, step=1)"
        );
    }

    #[test]
    fn test_range_zero_step() {
        let err = RowSelectionBuilder::range(0, 10, Some(0)).err().unwrap();
        assert_eq!(
            err.to_string(),
            "Invalid parameters: Invalid range parameters (`start < end` and `size >= 1` have to be satisfied): (start=0, end=10, step=0)"
        );
    }

    #[test]
    fn sparse_steps_do_not_allocate_a_bitmap_for_the_prefix() {
        let end = usize::MAX;
        let selection = RowSelectionBuilder::range(end - 5, end, Some(2)).unwrap();
        assert_eq!(selection.row_count(), 3);
        assert_eq!(selection.skipped_row_count(), end - 3);
    }

    #[test]
    fn test_range_large_step() {
        // step larger than range should select only the first element
        let selection = RowSelectionBuilder::range(5, 10, Some(100)).unwrap();
        assert_eq!(selection.row_count(), 1);
        assert_eq!(selection.skipped_row_count(), 9);
        assert!(selection.selects_any());
        assert_eq!(
            selection.iter().copied().collect::<Vec<_>>(),
            vec![
                RowSelector::skip(5),   // skips to index 5
                RowSelector::select(1), // index 5 is selected
                RowSelector::skip(4)    // skips to index 9
            ]
        );
    }
}
