use crate::domain::image_variant::*;
use flare_im_server_runtime::error::{ErrorCode, Result};
use std::io::{Cursor, Read, Write};
use variant_image::{
    DynamicImage, ImageDecoder, ImageEncoder, ImageFormat, ImageReader, Limits,
    codecs::png::PngEncoder,
};

pub fn run_child() -> ! {
    let exit = match render() {
        Ok(()) => 0,
        Err(e) if e.code() == Some(ErrorCode::InvalidParameter) => 2,
        Err(e) if e.code() == Some(ErrorCode::ResourceExhausted) => 3,
        Err(_) => 4,
    };
    std::process::exit(exit)
}

#[cfg(target_os = "linux")]
fn restrict() -> Result<()> {
    use rustix::process::{Resource, Rlimit, setrlimit};
    for (resource, limit) in [
        (Resource::Core, 0),
        (Resource::As, 768 << 20),
        (Resource::Cpu, 6),
    ] {
        setrlimit(
            resource,
            Rlimit {
                current: Some(limit),
                maximum: Some(limit),
            },
        )
        .map_err(|_| unavailable())?;
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn restrict() -> Result<()> {
    Err(unavailable())
}

fn render() -> Result<()> {
    restrict()?;
    let mut bytes = Vec::new();
    std::io::stdin()
        .lock()
        .take(SOURCE_LIMIT + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| unavailable())?;
    if bytes.len() as u64 > SOURCE_LIMIT {
        return Err(over_limit());
    }
    let format = variant_image::guess_format(&bytes).map_err(|_| invalid_image())?;
    if !matches!(
        format,
        ImageFormat::Jpeg | ImageFormat::Png | ImageFormat::Gif
    ) {
        return Err(invalid_image());
    }
    let mut reader = ImageReader::with_format(Cursor::new(&bytes), format);
    let mut limits = Limits::default();
    limits.max_alloc = Some(512 << 20);
    reader.limits(limits);
    let mut decoder = reader.into_decoder().map_err(|_| invalid_image())?;
    let (w, h) = decoder.dimensions();
    check_dimensions(w, h)?;
    if decoder.total_bytes() > 512 << 20 {
        return Err(over_limit());
    }
    let orientation = decoder.orientation().map_err(|_| invalid_image())?;
    // A still decode of GIF reads the first composited frame only. Rotate the
    // reduced image to avoid a second full-sized allocation.
    let image = DynamicImage::from_decoder(decoder).map_err(|_| invalid_image())?;
    drop(bytes);
    let long = w.max(h);
    let scale = |n: u32| (n * EDGE + long / 2) / long;
    let mut reduced = image.thumbnail_exact(scale(w), scale(h));
    drop(image);
    reduced.apply_orientation(orientation);
    let rgba = reduced.into_rgba8();
    let (width, height) = rgba.dimensions();
    let mut stdout = std::io::stdout().lock();
    for n in [w, h, width, height] {
        stdout
            .write_all(&n.to_be_bytes())
            .map_err(|_| unavailable())?;
    }
    // Four 8-bit channels at 2560 square plus PNG overhead fit under 32 MiB.
    // Parent bounds the pipe and never publishes before a clean child exit.
    PngEncoder::new(&mut stdout)
        .write_image(
            &rgba,
            width,
            height,
            variant_image::ExtendedColorType::Rgba8,
        )
        .map_err(|_| invalid_image())?;
    stdout.flush().map_err(|_| unavailable())
}
