//! A counted sequence or a sequence terminated by an absent row, followed by its trailer.

use core::marker::PhantomData;

use parity_scale_codec::{Compact, Encode, EncodeLike, Output};

use crate::boundary::{Batch, Failure, Reply};

pub(crate) trait Stream {
    type Item: Encode;
    type Tail: Encode;
    type Start: Encode;
    const TAGGED: bool;
}

impl<T: Encode> Stream for Vec<T> {
    type Item = T;
    type Tail = ();
    type Start = Compact<u32>;
    const TAGGED: bool = false;
}

impl<T: Encode> Stream for Batch<T> {
    type Item = T;
    type Tail = ();
    type Start = ();
    const TAGGED: bool = true;
}

impl<L: Stream<Tail = ()>, T: Encode> Stream for (L, T) {
    type Item = L::Item;
    type Tail = T;
    type Start = L::Start;
    const TAGGED: bool = L::TAGGED;
}

pub(crate) fn count(len: usize) -> Compact<u32> {
    Compact(u32::try_from(len).expect("the request fits the frame"))
}

pub(crate) type Streamed<R> = Result<Sent<R>, Failure>;

#[derive(Encode)]
pub(crate) struct Sent<R>(PhantomData<R>);

pub(crate) fn single<R: Reply, V: EncodeLike<R::Value>, D: Output>(
    value: &V,
    output: &mut D,
) -> Sent<R> {
    value.encode_to(output);
    Sent(PhantomData)
}

pub(crate) struct Sink<'send, R, D> {
    output: &'send mut D,
    request: PhantomData<R>,
}

impl<'send, R: Reply<Value: Stream>, D: Output> Sink<'send, R, D> {
    pub(crate) const fn new(output: &'send mut D) -> Self {
        Self { output, request: PhantomData }
    }

    pub(crate) fn start(&mut self, start: &<R::Value as Stream>::Start) {
        start.encode_to(self.output);
    }

    pub(crate) fn row<V: EncodeLike<<R::Value as Stream>::Item>>(&mut self, value: V) {
        if R::Value::TAGGED {
            Some(value).encode_to(self.output);
        } else {
            value.encode_to(self.output);
        }
    }

    pub(crate) fn finish<T: EncodeLike<<R::Value as Stream>::Tail>>(self, tail: &T) -> Sent<R> {
        if R::Value::TAGGED {
            None::<<R::Value as Stream>::Item>.encode_to(self.output);
        }
        tail.encode_to(self.output);
        Sent(self.request)
    }
}
