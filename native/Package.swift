// swift-tools-version: 6.2
// Run `make -C native apple` to build the local binary target.
import PackageDescription

let package = Package(
    name: "SeikaiStream",
    platforms: [.macOS(.v11), .iOS(.v15), .tvOS(.v15)],
    products: [.library(name: "SeikaiStream", targets: ["SeikaiStream"])],
    targets: [
        .binaryTarget(name: "CSeikaiStream", path: "dist/CSeikaiStream.xcframework"),
        .target(
            name: "SeikaiStream",
            dependencies: ["CSeikaiStream"],
            path: "apple",
            exclude: ["package.sh", "Smoke.swift", "avfoundation/test"],
            sources: ["SeikaiStream.swift", "avfoundation/SeikaiAVAsset.swift"]
        )
    ]
)
