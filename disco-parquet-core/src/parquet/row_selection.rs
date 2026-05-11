use crate::errors::DiscoParquetError;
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
            return Ok(vec![RowSelector::skip(start), RowSelector::select(end - start)].into());
        }

        let mut selectors = vec![RowSelector::skip(start)];

        // Select the first row and then alternate between skip and select
        for i in (start..end).step_by(step) {
            if i > start {
                selectors.push(RowSelector::skip(step - 1));
            }
            selectors.push(RowSelector::select(1));
        }
        let rows_so_far: usize = selectors.iter().map(|s| s.row_count).sum();
        // Add a skip to the last row of the range if `end - start` is not a multiple of `step`
        selectors.push(RowSelector::skip(end.saturating_sub(rows_so_far)));

        Ok(selectors.into())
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
        if indices.is_empty() {
            return Ok(vec![].into());
        }

        // Verify indices are sorted and unique
        for window in indices.windows(2) {
            if window[0] >= window[1] {
                return Err(DiscoParquetError::InvalidParameters(
                    "Indices must be sorted and unique".to_owned(),
                ));
            }
        }

        let mut selectors = Vec::new();
        let mut last_end = 0;

        for &idx in indices {
            if idx > last_end {
                selectors.push(RowSelector::skip(idx - last_end));
            }
            selectors.push(RowSelector::select(1));
            last_end = idx + 1;
        }

        Ok(selectors.into())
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
