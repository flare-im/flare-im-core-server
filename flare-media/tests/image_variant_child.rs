#![cfg(target_os = "linux")]
use flare_im_server_runtime::error::ErrorCode;
use flare_media::infrastructure::adapters::image_variant::channel;
use variant_image::{ImageEncoder, codecs::png::PngEncoder};

fn source(w: u32, h: u32) -> Vec<u8> {
    let mut png = Vec::new();
    PngEncoder::new(&mut png)
        .write_image(
            &vec![97; (w * h) as usize],
            w,
            h,
            variant_image::ExtendedColorType::L8,
        )
        .unwrap();
    png
}

#[tokio::test]
async fn supervised_child_rejects_invalid_inputs_recovers_and_delivers_a_complete_png() {
    let (renderer, worker) = channel();
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(worker.run(shutdown, env!("CARGO_BIN_EXE_flare-media").into()));
    for (input, code) in [
        (b"corrupt".to_vec(), ErrorCode::InvalidParameter),
        (source(16385, 1), ErrorCode::ResourceExhausted),
    ] {
        assert_eq!(
            renderer.render(input).await.err().unwrap().code(),
            Some(code)
        );
    }
    let input = source(8001, 5000);
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(20),
            renderer.render(input.clone())
        )
        .await
        .is_err()
    );
    let output = renderer.render(input).await.unwrap();
    assert_eq!((output.details.width, output.details.height), (2560, 1600));
    let image = variant_image::load_from_memory(&output.png)
        .unwrap()
        .into_rgba8();
    assert_eq!(image.dimensions(), (2560, 1600));
    assert_eq!(image.get_pixel(10, 10).0, [97, 97, 97, 255]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    assert!(renderer.render(vec![]).await.is_err());
}
