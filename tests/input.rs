use std::{
    convert::Infallible,
    future::{Future, poll_fn},
    path::PathBuf,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use http::{Request, StatusCode};
use hyper::body::{Body, Bytes, Frame};
use seda::{
    WriteError,
    input::{self, FormLimits, InputError, UploadLimits},
};
use serde::Deserialize;
use tokio::io::AsyncReadExt;

struct Frames(std::vec::IntoIter<Bytes>, bool);

impl Body for Frames {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        match self.0.next() {
            Some(data) => Poll::Ready(Some(Ok(Frame::data(data)))),
            None if self.1 => Poll::Pending,
            None => Poll::Ready(None),
        }
    }
}

fn request(media: &str, data: &[u8], chunk: usize) -> Request<Frames> {
    let frames: Vec<_> = data.chunks(chunk).map(Bytes::copy_from_slice).collect();
    Request::post("/?name=A%2BB+%E9%9B%AA")
        .header("content-type", media)
        .body(Frames(frames.into_iter(), false))
        .unwrap()
}

#[derive(Debug, Deserialize, PartialEq)]
struct Draft {
    message: String,
    #[serde(default)]
    agent_id: Vec<u64>,
}

#[tokio::test]
async fn form_checks_bytes_and_field_count_independently() {
    const MEDIA: &str = "application/x-www-form-urlencoded; charset=UTF-8";
    let data = b"message=+%E9%9B%AA%0D%0A+&agent_id=2&agent_id=7";
    let limits = FormLimits {
        bytes: data.len(),
        fields: 3,
    };
    let read = |limits| input::form::<Draft, _>(request(MEDIA, data, 3), limits);
    assert_eq!(
        read(limits).await.unwrap(),
        Draft {
            message: " 雪\r\n ".into(),
            agent_id: vec![2, 7]
        }
    );
    assert_eq!(
        read(FormLimits {
            bytes: data.len() - 1,
            ..limits
        })
        .await
        .unwrap_err(),
        InputError::Limit
    );
    assert_eq!(
        read(FormLimits {
            fields: 2,
            ..limits
        })
        .await
        .unwrap_err(),
        InputError::Limit
    );
    for data in [
        "message=a&message=b",
        "message=%ZZ",
        "message=%",
        "message=%FF",
        "message=a&agent_id=no",
    ] {
        assert_eq!(
            input::form::<Draft, _>(request(MEDIA, data.as_bytes(), 2), FormLimits::default())
                .await
                .unwrap_err(),
            InputError::Invalid,
            "{data}"
        );
    }
    let mut unsupported = request("text/plain", b"", 1);
    unsupported.body_mut().1 = true;
    assert_eq!(
        input::form::<Draft, _>(unsupported, limits)
            .await
            .unwrap_err(),
        InputError::Media
    );
    assert_eq!(
        WriteError::from(InputError::Media),
        WriteError::Public(StatusCode::UNSUPPORTED_MEDIA_TYPE)
    );
}

#[derive(Debug, Deserialize, PartialEq)]
struct Query {
    name: String,
}

#[derive(Debug, Deserialize, PartialEq)]
struct Nested {
    values: Vec<Query>,
}

#[tokio::test]
async fn query_and_json_can_read_the_same_request_once() {
    let data = r#"{"values":[{"name":"雪"}]}"#.as_bytes();
    let req = request("application/json", data, 2);
    assert_eq!(input::query::<Query>(req.uri()).unwrap().name, "A+B 雪");
    assert_eq!(
        input::json::<Nested, _>(req, data.len())
            .await
            .unwrap()
            .values[0]
            .name,
        "雪"
    );
    for uri in ["/?name=%C3", "/?name=%GG", "/?name=a&name=b"] {
        assert_eq!(
            input::query::<Query>(&uri.parse().unwrap()).unwrap_err(),
            InputError::Invalid
        );
    }
    let result =
        input::json::<Nested, _>(request("application/json", data, 2), data.len() - 1).await;
    assert_eq!(result.unwrap_err(), InputError::Limit);
    for bad in [&b"{"[..], &b"{\"values\":0}"[..]] {
        assert_eq!(
            input::json::<Nested, _>(request("application/json", bad, 1), 128)
                .await
                .unwrap_err(),
            InputError::Invalid
        );
    }
    let mut req = request("text/plain", b"", 1);
    req.body_mut().1 = true;
    assert_eq!(
        input::json::<Nested, _>(req, 128).await.unwrap_err(),
        InputError::Media
    );
}

const MULTIPART: &str = "multipart/form-data; boundary=example";

#[derive(Default)]
struct ReadProgress {
    frames: usize,
    frames_before_file: usize,
    written_while_reading: bool,
}

struct CountingUpload {
    prefix: Option<Bytes>,
    remaining: usize,
    scratch: PathBuf,
    progress: Arc<Mutex<ReadProgress>>,
}

impl Body for CountingUpload {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        const DATA: &[u8] = &[b'x'; 16 * 1024];
        if let Some(prefix) = self.prefix.take() {
            return Poll::Ready(Some(Ok(Frame::data(prefix))));
        }
        let next = match self.remaining {
            0 => return Poll::Ready(None),
            1 => Bytes::from_static(b"\r\n--example--\r\n"),
            _ => {
                let metadata = self
                    .scratch
                    .read_dir()
                    .unwrap()
                    .flatten()
                    .find_map(|dir| dir.path().join("32").metadata().ok());
                let mut progress = self.progress.lock().unwrap();
                progress.frames += 1;
                progress.frames_before_file += usize::from(metadata.is_none());
                progress.written_while_reading |= metadata.is_some_and(|meta| meta.len() != 0);
                Bytes::from_static(DATA)
            }
        };
        self.remaining -= 1;
        Poll::Ready(Some(Ok(Frame::data(next))))
    }
}

#[tokio::test]
async fn upload_backpressure_is_independent_of_preceding_parts() {
    for (limit, expected) in [(512 * 1024, Ok(())), (4096, Err(InputError::Limit))] {
        let scratch = tempfile::tempdir().unwrap();
        let mut prefix =
            "--example\r\nContent-Disposition: form-data; name=\"choice\"\r\n\r\n1\r\n".repeat(32);
        prefix.push_str("--example\r\nContent-Disposition: form-data; name=\"file\"; filename=\"draft.txt\"\r\n\r\n");
        let progress = Arc::new(Mutex::new(ReadProgress::default()));
        let req = Request::post("/")
            .header("content-type", MULTIPART)
            .body(CountingUpload {
                prefix: Some(prefix.into()),
                remaining: 33,
                scratch: scratch.path().to_owned(),
                progress: progress.clone(),
            })
            .unwrap();
        let upload = input::multipart(
            req,
            scratch.path(),
            UploadLimits {
                parts: 40,
                part_bytes: limit,
                total_bytes: 600_000,
            },
        )
        .await;
        let progress = progress.lock().unwrap();
        assert_eq!(progress.frames_before_file, 0);
        if expected.is_ok() {
            assert_eq!(upload.unwrap().parts()[32].bytes, 512 * 1024);
            assert_eq!(progress.frames, 32);
            assert!(progress.written_while_reading);
        } else {
            let error = upload.unwrap_err();
            assert_eq!(Some(&error), expected.as_ref().err());
            assert_eq!(
                WriteError::from(error),
                WriteError::Public(StatusCode::PAYLOAD_TOO_LARGE)
            );
            assert_eq!(progress.frames, 1);
        }
        assert_eq!(scratch.path().read_dir().unwrap().count(), 0);
    }
}

#[tokio::test]
async fn invalid_multipart_parameters_and_disposition_are_bad_requests() {
    let scratch = tempfile::tempdir().unwrap();
    let data = b"--example\r\nContent-Disposition: FORM-DATA; name=\"valid\"\r\n\r\nfirst\r\n--example\r\nContent-Disposition: attachment; name=\"invalid\"\r\n\r\nsecond\r\n--example--\r\n";
    let limits = UploadLimits {
        parts: 2,
        part_bytes: 16,
        total_bytes: 1024,
    };
    for media in [
        MULTIPART,
        "multipart/form-data; boundary=\"\"",
        "multipart/form-data",
    ] {
        let err = input::multipart(request(media, data, 3), scratch.path(), limits)
            .await
            .unwrap_err();
        assert_eq!(err, InputError::Invalid, "{media}");
        assert_eq!(
            WriteError::from(err),
            WriteError::Public(StatusCode::BAD_REQUEST)
        );
        assert_eq!(scratch.path().read_dir().unwrap().count(), 0);
    }
}

#[tokio::test]
async fn multipart_uses_the_named_parameter_in_either_order() {
    let scratch = tempfile::tempdir().unwrap();
    for disposition in [
        r#"form-data; name="document"; filename="sample name=April report.txt""#,
        r#"form-data; filename="sample name=April report.txt"; name="document""#,
        r#"FORM-DATA; FILENAME="sample name=April report.txt"; NAME="document""#,
    ] {
        let data = two_parts(&format!("Content-Disposition: {disposition}"));
        for chunk in [1, 3, data.len()] {
            let upload = input::multipart(
                request(MULTIPART, data.as_bytes(), chunk),
                scratch.path(),
                UploadLimits {
                    parts: 2,
                    part_bytes: 16,
                    total_bytes: data.len(),
                },
            )
            .await
            .unwrap();
            let parts = upload.parts();
            assert_eq!(parts[0].name, "valid");
            assert_eq!(parts[1].name, "document", "{disposition}");
            assert_eq!(
                parts[1].filename.as_deref(),
                Some("sample name=April report.txt")
            );
        }
    }
}

#[tokio::test]
async fn multipart_rejects_missing_names_and_conflicting_dispositions() {
    let scratch = tempfile::tempdir().unwrap();
    for headers in [
        "Content-Disposition: form-data; filename=\"sample name=April report.txt\"",
        "Content-Disposition: form-data; filename=\"note; name=April\"",
        "Content-Disposition: form-data; name=; filename=\"report.txt\"",
        "Content-Disposition: form-data; name=\"document\"; filename=\"report.txt",
        "Content-Disposition: form-data; name=\"document\"; filename=",
        "Content-Disposition: form-data; name=\"document\"; filename=April report.txt",
        "Content-Disposition: form-data; name=\"document\"; name=\"caption\"",
        "Content-Disposition: form-data; name=\"caption\"; NAME=\"document\"",
        "Content-Disposition: form-data; name=\"document\"; filename=report.txt; FILENAME=other.txt",
        "Content-Disposition: attachment; name=wrong\r\ncontent-disposition: form-data; name=document",
        "Content-Disposition: form-data; name=document\r\ncontent-disposition: attachment; name=wrong",
        "Content-Disposition: form-data; name=document\r\ncontent-disposition: form-data; name=other",
    ] {
        let data = two_parts(headers);
        for chunk in [1, 3, data.len()] {
            let err = input::multipart(
                request(MULTIPART, data.as_bytes(), chunk),
                scratch.path(),
                UploadLimits {
                    parts: 2,
                    part_bytes: 16,
                    total_bytes: data.len(),
                },
            )
            .await
            .unwrap_err();
            assert_eq!(err, InputError::Invalid, "{headers}");
            assert_eq!(
                WriteError::from(err),
                WriteError::Public(StatusCode::BAD_REQUEST)
            );
            assert_eq!(scratch.path().read_dir().unwrap().count(), 0);
        }
    }
}

#[tokio::test]
async fn multipart_preserves_quoted_empty_values_and_repeated_fields() {
    let scratch = tempfile::tempdir().unwrap();
    for (disposition, name, filename) in [
        (r#"form-data; name=""; filename="""#, "", Some("")),
        (
            r#"form-data; name=valid; filename="quoted\"; report.txt""#,
            "valid",
            Some("quoted\"; report.txt"),
        ),
        ("form-data; name=valid", "valid", None),
    ] {
        let data = two_parts(&format!("Content-Disposition: {disposition}"));
        let upload = input::multipart(
            request(MULTIPART, data.as_bytes(), 1),
            scratch.path(),
            UploadLimits {
                parts: 2,
                part_bytes: 16,
                total_bytes: data.len(),
            },
        )
        .await
        .unwrap();
        let [first, second] = upload.parts() else {
            panic!("expected two parts")
        };
        assert_eq!(first.name, "valid");
        assert_eq!(second.name, name);
        assert_eq!(second.filename.as_deref(), filename);
    }
}

fn two_parts(headers: &str) -> String {
    format!(
        "--example\r\nContent-Disposition: form-data; name=valid\r\n\r\nfirst\r\n--example\r\n{headers}\r\n\r\nsecond\r\n--example--\r\n"
    )
}

fn upload_data() -> Vec<u8> {
    b"--example\r\nContent-Disposition: form-data; name=\"files\"; filename=\"draft.txt\"\r\n\r\nalpha\r\n--example\r\nContent-Disposition: form-data; name=\"files\"; filename=\"other.txt\"\r\n\r\nbravo\r\n--example--\r\n".to_vec()
}

#[tokio::test]
async fn upload_checks_part_count_part_size_and_actual_total() {
    let scratch = tempfile::tempdir().unwrap();
    let data = upload_data();
    let limits = UploadLimits {
        parts: 2,
        part_bytes: 5,
        total_bytes: data.len(),
    };
    let read = |limits| input::multipart(request(MULTIPART, &data, 3), scratch.path(), limits);
    let files = read(limits).await.unwrap();
    assert_eq!(files.parts()[0].filename.as_deref(), Some("draft.txt"));
    assert_eq!(files.parts()[1].bytes, 5);
    let mut contents = String::new();
    files
        .open(0)
        .await
        .unwrap()
        .read_to_string(&mut contents)
        .await
        .unwrap();
    assert_eq!(contents, "alpha");
    drop(files);
    for limit in [
        UploadLimits { parts: 1, ..limits },
        UploadLimits {
            part_bytes: 4,
            ..limits
        },
        UploadLimits {
            total_bytes: data.len() - 1,
            ..limits
        },
    ] {
        assert_eq!(read(limit).await.unwrap_err(), InputError::Limit);
        assert_eq!(scratch.path().read_dir().unwrap().count(), 0);
    }
    assert_eq!(
        input::multipart(request("text/plain", &data, 3), scratch.path(), limits)
            .await
            .unwrap_err(),
        InputError::Media
    );
    for (media, data) in [
        ("multipart/form-data", data.as_slice()),
        (MULTIPART, &data[..data.len() - 16]),
    ] {
        assert_eq!(
            input::multipart(request(media, data, 3), scratch.path(), limits)
                .await
                .unwrap_err(),
            InputError::Invalid
        );
        assert_eq!(scratch.path().read_dir().unwrap().count(), 0);
    }
}

#[tokio::test]
async fn large_parts_stream_but_metadata_cannot_grow_without_progress() {
    let scratch = tempfile::tempdir().unwrap();
    let data = format!(
        "--example\r\nContent-Disposition: form-data; name=\"files\"; filename=\"draft.txt\"\r\n\r\n{}\r\n--example--\r\n",
        "x".repeat(128 * 1024)
    );
    let limits = UploadLimits {
        parts: 1,
        part_bytes: 128 * 1024,
        total_bytes: 256 * 1024,
    };
    let files = input::multipart(
        request(MULTIPART, data.as_bytes(), data.len()),
        scratch.path(),
        limits,
    )
    .await
    .unwrap();
    assert_eq!(files.parts()[0].bytes, 128 * 1024);
    drop(files);
    let no_progress = format!("--example\r\nX-Header: {}", "x".repeat(80 * 1024));
    assert_eq!(
        input::multipart(
            request(MULTIPART, no_progress.as_bytes(), 4096),
            scratch.path(),
            limits
        )
        .await
        .unwrap_err(),
        InputError::Limit
    );
    assert_eq!(scratch.path().read_dir().unwrap().count(), 0);
}

#[tokio::test]
async fn dropping_a_pending_upload_deletes_parts() {
    let scratch = tempfile::tempdir().unwrap();
    let data = upload_data();
    let mut req = request(MULTIPART, &data[..data.len() - 16], 3);
    req.body_mut().1 = true;
    let mut upload = Box::pin(input::multipart(
        req,
        scratch.path(),
        UploadLimits {
            parts: 2,
            part_bytes: 128,
            total_bytes: 1024,
        },
    ));
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        poll_fn(|cx| {
            assert!(upload.as_mut().poll(cx).is_pending());
            if scratch
                .path()
                .read_dir()
                .unwrap()
                .flatten()
                .any(|entry| entry.path().join("0").is_file())
            {
                Poll::Ready(())
            } else {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }),
    )
    .await
    .unwrap();
    drop(upload);
    assert_eq!(scratch.path().read_dir().unwrap().count(), 0);
}
