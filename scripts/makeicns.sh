#!/bin/sh
set -e

usage() {
    cat <<EOF
$0: Make a macOS icns file from the Mouskip PNG icon with ImageMagick and iconutil.

Follows the Big Sur+ icon template:
  - 1024x1024 canvas
  - rounded app artwork scaled to the central 824x824 icon area
  - transparent padding outside the artwork so the Dock/Finder render it
    like other first-party macOS apps.

usage: $0 [PNG [ICNS [ICONSET]]]

ARGUMENTS
    PNG     The PNG file to convert
            Defaults to ./lan-mouse-gtk/resources/icons/256x256/apps/io.github.lucgray.Mouskip.png
    ICNS    The icns file to create
            Defaults to ./target/icon.icns
    ICONSET The iconset directory to create
            Defaults to ./target/icon.iconset
            This is just a temporary directory
EOF
}

if [ "$1" = "-h" ] || [ "$1" = "--help" ]; then
    usage
    exit 0
fi

png="${1:-./lan-mouse-gtk/resources/icons/256x256/apps/io.github.lucgray.Mouskip.png}"
icns="${2:-./target/icon.icns}"
iconset="${3:-./target/icon.iconset}"

set -u

workdir="$(dirname "$iconset")/icon-work"
rm -rf "$iconset" "$workdir"
mkdir -p "$iconset" "$workdir"

if command -v magick >/dev/null 2>&1; then
    MAGICK=magick
else
    MAGICK=convert
fi

CANVAS=1024
ARTWORK=824
ARTWORK_OFFSET=$(( (CANVAS - ARTWORK) / 2 ))

# Render the rounded Mouskip artwork once at the macOS template size,
# then derive every iconset raster from that master for consistent proportions.
"$MAGICK" -size ${CANVAS}x${CANVAS} xc:none \
    \( "$png" -resize ${ARTWORK}x${ARTWORK} \) \
    -geometry +${ARTWORK_OFFSET}+${ARTWORK_OFFSET} -composite \
    -colorspace sRGB -type TrueColorAlpha PNG32:"$workdir/icon-1024.png"

for size in 1024 512 256 128 64 32 16; do
    "$MAGICK" "$workdir/icon-1024.png" -resize ${size}x${size} \
        -colorspace sRGB -type TrueColorAlpha PNG32:"$workdir/${size}.png"
done

cp "$workdir/1024.png" "$iconset"/icon_512x512@2x.png
cp "$workdir/512.png"  "$iconset"/icon_512x512.png
cp "$workdir/512.png"  "$iconset"/icon_256x256@2x.png
cp "$workdir/256.png"  "$iconset"/icon_256x256.png
cp "$workdir/256.png"  "$iconset"/icon_128x128@2x.png
cp "$workdir/128.png"  "$iconset"/icon_128x128.png
cp "$workdir/64.png"   "$iconset"/icon_32x32@2x.png
cp "$workdir/32.png"   "$iconset"/icon_32x32.png
cp "$workdir/32.png"   "$iconset"/icon_16x16@2x.png
cp "$workdir/16.png"   "$iconset"/icon_16x16.png

mkdir -p "$(dirname "$icns")"

# The menu-bar template is generated from the source icon and committed because
# deriving it requires color separation, not just an alpha-channel conversion.
cp "build-aux/macos/menubar-template.png" "$(dirname "$icns")/menubar-template.png"

if ! iconutil -c icns "$iconset" -o "$icns"; then
    if ! command -v perl >/dev/null 2>&1; then
        echo "iconutil failed and perl is not available for the fallback icns writer" >&2
        exit 1
    fi

    echo "iconutil rejected the iconset; writing icns directly" >&2
    perl - "$icns" "$iconset" <<'PERL'
use strict;
use warnings;

my ($icns, $iconset) = @ARGV;
my @icons = (
    [ 'icp4', "$iconset/icon_16x16.png" ],
    [ 'ic11', "$iconset/icon_16x16\@2x.png" ],
    [ 'icp5', "$iconset/icon_32x32.png" ],
    [ 'ic12', "$iconset/icon_32x32\@2x.png" ],
    [ 'ic07', "$iconset/icon_128x128.png" ],
    [ 'ic13', "$iconset/icon_128x128\@2x.png" ],
    [ 'ic08', "$iconset/icon_256x256.png" ],
    [ 'ic14', "$iconset/icon_256x256\@2x.png" ],
    [ 'ic09', "$iconset/icon_512x512.png" ],
    [ 'ic10', "$iconset/icon_512x512\@2x.png" ],
);

my $body = '';
for my $icon (@icons) {
    my ($type, $path) = @$icon;
    open my $fh, '<:raw', $path or die "$path: $!";
    local $/;
    my $png = <$fh>;
    $body .= $type . pack('N', length($png) + 8) . $png;
}

open my $out, '>:raw', $icns or die "$icns: $!";
print {$out} 'icns' . pack('N', length($body) + 8) . $body;
PERL
fi
