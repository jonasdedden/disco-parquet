use either::Either;

pub trait TakeOptIterator: Iterator {
    fn take_opt(self, n: Option<usize>) -> Either<std::iter::Take<Self>, Self>
    where
        Self: Sized,
    {
        match n {
            Some(n) => Either::Left(self.take(n)),
            None => Either::Right(self),
        }
    }
}

impl<T: Iterator> TakeOptIterator for T {}

#[cfg(test)]
mod tests {
    use crate::utils::itertools::TakeOptIterator;

    #[test]
    fn test_take_opt() {
        assert_eq!(
            (0..10).take_opt(None).collect::<Vec<i64>>(),
            vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9]
        );
        assert_eq!(
            (0..10).take_opt(Some(15)).collect::<Vec<i64>>(),
            vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9]
        );
        assert_eq!(
            (0..10).take_opt(Some(0)).collect::<Vec<i64>>(),
            Vec::<i64>::new()
        );
        assert_eq!((0..10).take_opt(Some(1)).collect::<Vec<i64>>(), vec![0]);
        assert_eq!(
            (0..10).take_opt(Some(3)).collect::<Vec<i64>>(),
            vec![0, 1, 2]
        );
    }
}
