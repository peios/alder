# shellcheck shell=bash
# What the QEMU rigs share: the guest packages, the kernel modules of each
# filesystem and the empty images. Sourced by tools/powercut/run and
# tools/fsqual/run, which set K, WORK and PKGS first.

# Every library directory of the unpacked packages.
libraries() {
    local d
    for d in "$PKGS"/*/usr/lib/x86_64-linux-gnu "$PKGS"/*/lib/x86_64-linux-gnu; do
        [[ -d $d ]] && printf '%s:' "$d"
    done
}

# Download and unpack what the guests need. Nothing is installed on the host.
packages() {
    mkdir -p "$PKGS/deb"
    (cd "$PKGS/deb" && apt-get download "linux-image-$K" xfsprogs libinih1 liburcu8t64 \
        libblkid1 libuuid1 btrfs-progs f2fs-tools zfsutils-linux libnvpair3linux \
        libuutil3linux libzfs7linux libzpool7linux jfsutils nilfs-tools udftools)
    local deb name
    for deb in "$PKGS"/deb/*.deb; do
        name=$(dpkg-deb -f "$deb" Package)
        mkdir -p "$PKGS/$name"
        dpkg-deb -x "$deb" "$PKGS/$name"
    done
}

# module FILESYSTEM NAME... unpacks a filesystem's modules into the guest's
# root and writes their load order, dependencies first.
module() {
    local name path file order=$WORK/root/modules/$1.order
    shift
    for name in "$@"; do
        path=$(grep -E "/$name\.ko(\.zst)?:" "/lib/modules/$K/modules.dep" | cut -d: -f1)
        for path in $(grep -E "/$name\.ko(\.zst)?:" "/lib/modules/$K/modules.dep" |
            cut -d: -f2 | tr ' ' '\n' | tac) "$path"; do
            file=$(basename "${path%.zst}")
            zstd -dqf "/lib/modules/$K/$path" -o "$WORK/root/modules/$file"
            # Two modules of one filesystem may share a dependency.
            grep -qxs "$file" "$order" || echo "$file" >> "$order"
        done
    done
}

# zfs_tools ROOT copies zpool, zfs and their libraries into a guest's root.
# ZFS has no tool that prepares an image on the host, so the guest makes and
# imports the pool.
zfs_tools() {
    local tool library
    mkdir -p "$1"/{sbin,lib,lib64,etc/zfs}
    for tool in zpool zfs; do
        install -m755 "$PKGS/zfsutils-linux/usr/sbin/$tool" "$1/sbin/$tool"
        LD_LIBRARY_PATH=$(libraries) ldd "$PKGS/zfsutils-linux/usr/sbin/$tool" |
            awk '$2 == "=>" { print $3 } $1 ~ /^\/lib64\// { print $1 }'
    done | sort -u | while read -r library; do
        case $library in
            /lib64/*) cp -L "$library" "$1/lib64/" ;;
            *) cp -L "$library" "$1/lib/" ;;
        esac
    done
}

# image FILESYSTEM FILE SIZE makes an empty filesystem, where a host tool can.
image() {
    rm -f "$2"
    truncate -s "$3" "$2"
    # ext4 would otherwise finish its tables in the background, after mount.
    local ext4=(mkfs.ext4 -q -F -m 0 -E "lazy_itable_init=0,lazy_journal_init=0")
    case $1 in
        ext4) "${ext4[@]}" "$2" ;;
        ext2 | ext3) "mkfs.$1" -q -F -m 0 "$2" ;;
        overlay)
            # The layers exist from the start. Made in the guest, a power cut
            # could remove them, and then nothing could mount the overlay.
            mkdir -p "$WORK/layers"/{lower,upper,work}
            "${ext4[@]}" -d "$WORK/layers" "$2"
            ;;
        xfs) LD_LIBRARY_PATH=$(libraries) "$PKGS/xfsprogs/usr/sbin/mkfs.xfs" -q -f "$2" ;;
        btrfs) LD_LIBRARY_PATH=$(libraries) "$PKGS/btrfs-progs/usr/sbin/mkfs.btrfs" -q -f "$2" ;;
        f2fs) LD_LIBRARY_PATH=$(libraries) "$PKGS/f2fs-tools/usr/sbin/mkfs.f2fs" -q -f "$2" ;;
        # mkntfs warns at length that an image file is not a disk.
        ntfs3) mkntfs -q -F -f "$2" 2> /dev/null ;;
        exfat) mkfs.exfat -q "$2" ;;
        vfat) mkfs.vfat -F 32 "$2" > /dev/null ;;
        jfs) LD_LIBRARY_PATH=$(libraries) "$PKGS/jfsutils/usr/sbin/mkfs.jfs" -q "$2" > /dev/null ;;
        nilfs2) LD_LIBRARY_PATH=$(libraries) "$PKGS/nilfs-tools/usr/sbin/mkfs.nilfs2" -q "$2" ;;
        udf)
            LD_LIBRARY_PATH=$(libraries) "$PKGS/udftools/usr/sbin/mkudffs" --media-type=hd \
                --blocksize=512 "$2" > /dev/null
            ;;
        # The guest makes the pool, on one partition that spans the disk.
        zfs) echo 'type=83' | sfdisk -q "$2" > /dev/null ;;
        # tmpfs lives in the guest's memory, 9p in a directory of the host.
        tmpfs | 9p) ;;
        *)
            echo "unknown filesystem: $1" >&2
            exit 1
            ;;
    esac
}
